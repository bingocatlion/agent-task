// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
)

// Ordinary dispatch adds admission mutex keys and may pin asset versions.
// These are part of the frozen snapshot even though the offline import did
// not need to populate them.
var scyllaMySQLRuntimePostWriteRelations = mysqlReverseRelationsFor([]reverseManifestRelation{
	{"run_admission_locks", "id:s", "id", ""},
	{"run_asset_pins", "run_id:s asset_kind:s asset_id:s version:i hash:s created_at:d", "run_id, asset_kind, asset_id", ""},
	{"engine_instances", "instance_id:s role:s control_url:s workspace_host:s heartbeat_at:d lease_until:d", "instance_id", ""},
})

var scyllaMySQLRuntimeCheckpointRelations = mysqlReverseRelationsFor([]reverseManifestRelation{
	{"run_workspace_checkpoints", "run_id:s archive_id:s archive_bytes:i archive_chunks:i save_failures:i save_retry_at:d archive:x sha256:s last_used_at:d saved_at:d follow_up:b error:s lease_handoff_id:s lease_token:s lease_until:d lease_renewed_at:d restore_status:s restore_started:d restore_error:s released_at:d", "run_id", ""},
	{"run_workspace_checkpoint_chunks", "run_id:s archive_id:s sequence:i data:x created_at:d", "run_id, archive_id, sequence", ""},
})

var errScyllaMySQLRuntimePostWrite = errors.New("SQL 065 post-write audit requires the exact authorized project and all three durably fenced stores")

// ScyllaMySQLRuntimePostWriteAudit binds a stopped ordinary MySQL candidate to
// its first dispatch and present rows. The report is evidence for reconciliation.
type ScyllaMySQLRuntimePostWriteAudit struct {
	Kind                string                   `json:"kind"`
	Version             int                      `json:"version"`
	Binding             ScyllaMySQLReturnBinding `json:"binding"`
	AuthoritySHA256     string                   `json:"authoritySha256"`
	SourceBindingSHA256 string                   `json:"sourceBindingSha256"`
	FirstDispatchSHA256 string                   `json:"firstDispatchSha256"`
	FirstRunID          string                   `json:"firstRunId"`
	CandidateRowsSHA256 string                   `json:"candidateRowsSha256"`
	RowCounts           map[string]int           `json:"rowCounts"`
}

// AuditScyllaMySQLRuntimePostWrite holds a consistent candidate snapshot while
// independently verifying the other stores through the pinned source callback.
func AuditScyllaMySQLRuntimePostWrite(ctx context.Context, db *sql.DB, i ScyllaMySQLReturnIntent, authoritySHA string,
	sources ScyllaMySQLReturnSource,
) (ScyllaMySQLRuntimePostWriteAudit, error) {
	return InspectScyllaMySQLRuntimePostWrite(ctx, db, i, authoritySHA, sources, nil)
}

// ScyllaMySQLRuntimePostWriteInspection reads the authorized, frozen inputs to
// reconciliation. Readers are valid only during inspection and limited to
// the audited tables and project. Publish any derived plan after Inspect returns successfully.
type ScyllaMySQLRuntimePostWriteInspection func(report ScyllaMySQLRuntimePostWriteAudit, baseline ScyllaMySQLReverseCandidateInput,
	readTable func(context.Context, string, func(MySQLReverseStageRow) error) error,
	readRoot func(context.Context, string, func(*MySQLSettledMigrationRoot) error) error) error

// ScyllaMySQLRuntimeArchiveSource reconstructs the pinned source using the
// complete authenticated SQL 053 archive and the original frozen MySQL store.
// It applies when the live ScyllaDB target already contains append data.
type ScyllaMySQLRuntimeArchiveSource func(context.Context, []ScyllaMySQLNativeRow,
	func(ScyllaMySQLReverseCandidateInput, string, func(context.Context) error) error) error

type ScyllaMySQLRuntimeArchiveInspection func(report ScyllaMySQLRuntimePostWriteAudit, baseline ScyllaMySQLReverseCandidateInput,
	readTable func(context.Context, string, func(MySQLReverseStageRow) error) error,
	readRoot func(context.Context, string, func(*MySQLSettledMigrationRoot) error) error,
	checkFences func(context.Context) error) error

func InspectScyllaMySQLRuntimePostWrite(ctx context.Context, db *sql.DB, i ScyllaMySQLReturnIntent, authoritySHA string,
	sources ScyllaMySQLReturnSource, inspect ScyllaMySQLRuntimePostWriteInspection,
) (ScyllaMySQLRuntimePostWriteAudit, error) {
	var callback ScyllaMySQLRuntimeArchiveInspection
	if inspect != nil {
		callback = func(report ScyllaMySQLRuntimePostWriteAudit, baseline ScyllaMySQLReverseCandidateInput,
			readTable func(context.Context, string, func(MySQLReverseStageRow) error) error,
			readRoot func(context.Context, string, func(*MySQLSettledMigrationRoot) error) error,
			_ func(context.Context) error,
		) error {
			return inspect(report, baseline, readTable, readRoot)
		}
	}
	report, err := inspectScyllaMySQLRuntimePostWrite(ctx, db, i, authoritySHA, sources, nil, callback)
	return report, sanitizeMySQLReverseCandidateError(err)
}

func InspectScyllaMySQLRuntimePostWriteFromArchive(ctx context.Context, db *sql.DB, i ScyllaMySQLReturnIntent,
	authoritySHA string, source ScyllaMySQLRuntimeArchiveSource, inspect ScyllaMySQLRuntimeArchiveInspection,
) (ScyllaMySQLRuntimePostWriteAudit, error) {
	report, err := inspectScyllaMySQLRuntimePostWrite(ctx, db, i, authoritySHA, nil, source, inspect)
	return report, sanitizeMySQLReverseCandidateError(err)
}

func inspectScyllaMySQLRuntimePostWrite(ctx context.Context, db *sql.DB, i ScyllaMySQLReturnIntent, authoritySHA string,
	sources ScyllaMySQLReturnSource, sourceArchive ScyllaMySQLRuntimeArchiveSource, inspect ScyllaMySQLRuntimeArchiveInspection,
) (ScyllaMySQLRuntimePostWriteAudit, error) {
	var zero ScyllaMySQLRuntimePostWriteAudit
	if err := i.Validate(); err != nil {
		return zero, err
	}
	if db == nil || (sources == nil) == (sourceArchive == nil) || !migrationDigestPattern.MatchString(authoritySHA) {
		return zero, errScyllaMySQLRuntimePostWrite
	}
	conn, unlock, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, err
	}
	defer unlock()
	if err := checkScyllaMySQLFrozenReaderScope(ctx, conn, i, scyllaFirstWriteMetadataGrant); err != nil {
		return zero, err
	}
	if err := lockScyllaMySQLCandidateSnapshot(ctx, conn); err != nil {
		return zero, err
	}
	defer releaseScyllaMySQLCandidateSnapshot(conn)
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return zero, err
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()

	authority, grant, baseline, first, err := readScyllaMySQLRuntimePostWriteAuthority(ctx, tx, i, authoritySHA)
	if err != nil {
		return zero, err
	}
	checkAccounts := func(ctx context.Context) error {
		if err := checkScyllaMySQLFrozenReaderScope(ctx, tx, i, scyllaFirstWriteMetadataGrant); err != nil {
			return err
		}
		for _, role := range []ScyllaMySQLFirstWriteRoleGrants{grant.Manifest.API, grant.Manifest.Worker} {
			if err := checkScyllaFirstWriteRoleGrants(ctx, tx, grant.Manifest.Database, scyllaMySQLAuthorityRoleGrants(role), true); err != nil {
				return err
			}
		}
		return nil
	}
	if err := checkAccounts(ctx); err != nil {
		return zero, err
	}
	runtimeRelations := slices.Clone(scyllaMySQLRuntimePostWriteRelations)
	if grant.Manifest.WorkspaceCheckpoints {
		runtimeRelations = append(runtimeRelations, scyllaMySQLRuntimeCheckpointRelations...)
	}
	var archived []ScyllaMySQLNativeRow
	var collect func(ScyllaMySQLNativeRow) error
	if sourceArchive != nil {
		collect = func(row ScyllaMySQLNativeRow) error {
			archived = append(archived, row)
			return nil
		}
	}
	if err := checkScyllaMySQLRuntimePostWriteInventory(ctx, tx, i, baseline, runtimeRelations, collect); err != nil {
		return zero, err
	}
	if sourceArchive != nil {
		sources = func(ctx context.Context, consume func(ScyllaMySQLReverseCandidateInput, string, func(context.Context) error) error) error {
			return sourceArchive(ctx, archived, consume)
		}
	}

	var report ScyllaMySQLRuntimePostWriteAudit
	completed := false
	err = sources(ctx, func(input ScyllaMySQLReverseCandidateInput, binding string, recheck func(context.Context) error) error {
		if completed || recheck == nil || input.Proof != i.Stage.Source || binding != authority.SourceBindingSHA256 ||
			input.NativeSnapshotSHA256 != baseline.NativeSnapshotSHA256 || !mysqlReverseServerUUID.MatchString(input.OriginalServerUUID) ||
			mysqlReverseHash(input.OriginalServerUUID) != baseline.OriginalMySQLSHA256 {
			return errScyllaMySQLRuntimePostWrite
		}
		dispatchSHA, err := mysqlReverseReceiptSHA256(first)
		if err != nil {
			return err
		}
		relations := append(scyllaMySQLReverseRelations(i.Stage.Source.Format), scyllaMySQLRunnerHistoryRelations()...)
		relations = append(relations, scyllaCheckpointRelations...)
		relations = append(relations, runtimeRelations...)
		rowsSHA, counts, err := digestMySQLReverseBoundRows(ctx, tx, relations,
			[]string{"mantis/sql065/post-write/v1", authoritySHA, binding, dispatchSHA})
		if err != nil {
			return err
		}
		report = ScyllaMySQLRuntimePostWriteAudit{
			Kind: "scylladb-mysql-runtime-post-write-audit", Version: 1, Binding: i.Binding(),
			AuthoritySHA256: authoritySHA, SourceBindingSHA256: binding, FirstDispatchSHA256: dispatchSHA,
			FirstRunID: first.RunID, CandidateRowsSHA256: rowsSHA, RowCounts: counts,
		}
		if inspect != nil {
			readTable := func(ctx context.Context, table string, visit func(MySQLReverseStageRow) error) error {
				index := slices.IndexFunc(relations, func(relation mysqlReverseRelation) bool { return relation.name == table })
				if index < 0 || visit == nil {
					return errScyllaMySQLRuntimePostWrite
				}
				return visitMySQLReverseBaselineRelation(ctx, tx, relations[index], visit)
			}
			readRoot := func(ctx context.Context, key string, visit func(*MySQLSettledMigrationRoot) error) error {
				if !mysqlDispatchAuditKey.MatchString(key) || visit == nil {
					return errScyllaMySQLRuntimePostWrite
				}
				root, err := readMySQLSettledMigrationRootWithArchivedWorkspaces(ctx, tx, i.Stage.Source.ProjectID, key, grant.Manifest.WorkspaceCheckpoints)
				if err != nil {
					return err
				}
				defer func() { root.tx = nil }()
				return visit(root)
			}
			view := report
			view.RowCounts = maps.Clone(counts)
			if err := inspect(view, input, readTable, readRoot, func(ctx context.Context) error {
				if err := recheck(ctx); err != nil {
					return err
				}
				return checkAccounts(ctx)
			}); err != nil {
				return err
			}
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		if err := checkAccounts(ctx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		completed = true
		return nil
	})
	if err != nil {
		return zero, err
	}
	if !completed {
		return zero, errScyllaMySQLRuntimePostWrite
	}
	return report, nil
}

func readScyllaMySQLRuntimePostWriteAuthority(ctx context.Context, tx *sql.Tx, i ScyllaMySQLReturnIntent, authoritySHA string) (
	authority ScyllaMySQLRuntimeAuthority, grant ScyllaMySQLFirstWriteGrantRelease, baseline ScyllaMySQLActivationBaseline,
	first ScyllaMySQLRuntimeFirstDispatch, err error,
) {
	var decision ScyllaMySQLOrdinaryReturnDecision
	for _, journal := range []struct {
		name    string
		receipt any
	}{
		{scyllaMySQLRuntimeAuthorityTable, &authority},
		{scyllaMySQLRuntimeFirstDispatchTable, &first},
		{scyllaMySQLFirstWriteTable, &grant},
		{scyllaMySQLOrdinaryReturnTable, &decision},
		{scyllaMySQLActivationBaselineTable, &baseline},
	} {
		if err := checkScyllaMySQLActivationCatalog(ctx, tx, journal.name); err != nil {
			return authority, grant, baseline, first, err
		}
		found, err := readStrictMongoMySQLReverseReceipt(ctx, tx, journal.name, journal.receipt)
		if err != nil || !found {
			return authority, grant, baseline, first, errScyllaMySQLRuntimePostWrite
		}
	}
	if authority.Binding != i.Binding() || decision.Baseline != baseline ||
		!migrationDigestPattern.MatchString(authority.TLSIdentitySHA256) ||
		!migrationDigestPattern.MatchString(authority.SourceBindingSHA256) {
		return authority, grant, baseline, first, errScyllaMySQLRuntimePostWrite
	}
	session := ScyllaMySQLRuntimeSessionIntent{
		CandidateIdentitySHA256: authority.Binding.CandidateIdentitySHA256, VerifiedGrantSHA256: authority.VerifiedGrantSHA256,
		ProjectID: i.Stage.Source.ProjectID, AuthoritySHA256: authoritySHA, Phase: ScyllaMySQLRuntimeResume,
	}
	// A stopped account has the same audited grant manifest as at startup.
	for _, role := range []ScyllaMySQLFirstWriteRoleGrants{grant.Manifest.API, grant.Manifest.Worker} {
		session.ProcessRole = role.Role
		if _, err := scyllaMySQLRuntimeSessionRole(session, grant, i.Stage.Candidate.Database, role.Account); err != nil {
			return authority, grant, baseline, first, err
		}
	}
	err = checkScyllaMySQLRuntimeAuthority(ctx, tx, session, grant, decision, authority.TLSIdentitySHA256, true)
	return authority, grant, baseline, first, err
}

func checkScyllaMySQLRuntimePostWriteInventory(ctx context.Context, tx *sql.Tx, i ScyllaMySQLReturnIntent,
	baseline ScyllaMySQLActivationBaseline, runtimeRelations []mysqlReverseRelation, archive func(ScyllaMySQLNativeRow) error,
) error {
	if err := checkScyllaMySQLReverseCatalogForIntent(ctx, tx, i.Stage); err != nil {
		return err
	}
	stage, found, err := readScyllaMySQLCandidateReceipt(ctx, tx)
	stageSHA, hashErr := mysqlReverseReceiptSHA256(stage)
	if err != nil || !found || hashErr != nil || stageSHA != i.VerifiedStageSHA256 || stage.Source != i.Stage.Source || stage.NativeRows <= 0 ||
		stage.NativeSnapshotSHA256 != baseline.NativeSnapshotSHA256 || stage.OriginalMySQLServerSHA256 != baseline.OriginalMySQLSHA256 {
		return errScyllaMySQLRuntimePostWrite
	}
	history, _, found, err := readScyllaMySQLReconciliationReceipt(ctx, tx)
	historySHA, hashErr := mysqlReverseReceiptSHA256(history)
	if err != nil || !found || hashErr != nil || historySHA != i.VerifiedReconciliationSHA256 || history.Version != 2 {
		return errScyllaMySQLRuntimePostWrite
	}
	digest, rows, err := visitScyllaMySQLArchive(ctx, tx, archive)
	if err != nil || digest != i.Stage.Source.NativeEvidenceSHA256 || rows != stage.NativeRows {
		return errScyllaMySQLRuntimePostWrite
	}
	if err := checkCheckpointCatalog(ctx, tx, i.VerifiedStageSHA256, false); err != nil {
		return err
	}
	runnerCatalog, err := readScyllaMySQLRunnerHistoryCatalog(ctx, tx, stage, false)
	if err != nil {
		return err
	}
	if runnerCatalog.VerifiedStageSHA256 != i.VerifiedStageSHA256 {
		return errScyllaMySQLRuntimePostWrite
	}
	additionalRelations := []string{
		recoveryGrantTable, recoveryReceiptTable, scyllaMySQLActivationBaselineTable, scyllaMySQLOrdinaryReturnTable,
		scyllaMySQLFirstWriteTable, scyllaMySQLRuntimeAuthorityTable, scyllaMySQLRuntimeFirstDispatchTable,
	}
	for _, relation := range runtimeRelations {
		additionalRelations = append(additionalRelations, relation.name)
	}
	if err := checkScyllaMySQLCandidateInventory(ctx, tx, false, true, false, false, i.Stage.Source.Format, true, additionalRelations...); err != nil {
		return err
	}
	if err := checkMySQLReverseRowCatalog(ctx, tx, runtimeRelations); err != nil {
		return err
	}
	project := i.Stage.Source.ProjectID
	var invalid bool
	err = tx.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM projects) <> 1
		OR NOT EXISTS (SELECT 1 FROM projects WHERE CAST(id AS BINARY)=?)
		OR EXISTS (SELECT 1 FROM runs WHERE NOT (CAST(JSON_UNQUOTE(JSON_EXTRACT(execution_context, '$.projectId')) AS BINARY) <=> ?))
		OR EXISTS (SELECT 1 FROM run_dispatch_keys WHERE NOT (CAST(project_id AS BINARY) <=> ?))
		OR EXISTS (SELECT 1 FROM definition_revisions WHERE NOT (CAST(kind AS BINARY) <=> 'workflow'))
		OR EXISTS (SELECT 1 FROM engine_instances WHERE lease_until IS NULL OR lease_until > UTC_TIMESTAMP(6))`,
		project, project, project).Scan(&invalid)
	if err != nil {
		return err
	}
	if invalid {
		return errScyllaMySQLRuntimePostWrite
	}
	return checkMySQLMigrationQuiescence(ctx, tx, project, false)
}
