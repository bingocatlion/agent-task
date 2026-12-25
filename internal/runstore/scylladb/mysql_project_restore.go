// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

const (
	scyllaRestorePrepareScope = "isolated-settled-project-worker-restore-prepared"
	scyllaRestoreCommitScope  = "isolated-settled-project-worker-restore-committed"
)

type MySQLScyllaProjectRestoreIntent struct {
	Return              executionstorage.ScyllaMySQLReturnIntent
	AuthorizationSHA256 string
	AuditSHA256         string
	Restorer            string
}

type MySQLScyllaProjectRestoreReceipt struct {
	Kind                   string                                    `json:"kind"`
	Version                int                                       `json:"version"`
	Binding                executionstorage.ScyllaMySQLReturnBinding `json:"binding"`
	AuthorizationSHA256    string                                    `json:"authorizationSha256"`
	AuditSHA256            string                                    `json:"auditSha256"`
	SourceBindingSHA256    string                                    `json:"sourceBindingSha256"`
	RestoreReleaseSHA256   string                                    `json:"restoreReleaseSha256"`
	RestoreJournalID       gocql.UUID                                `json:"restoreJournalId"`
	NativeSnapshotSHA256   string                                    `json:"nativeSnapshotSha256"`
	CandidateTypedSHA256   string                                    `json:"candidateTypedSha256"`
	RunnerHistorySHA256    string                                    `json:"runnerHistorySha256"`
	Restorer               string                                    `json:"restorer"`
	RestoredName           string                                    `json:"restoredName"`
	PreviousProjectSHA256  string                                    `json:"previousProjectSha256"`
	RestoredProjectSHA256  string                                    `json:"restoredProjectSha256"`
	PreviousProjectVersion int64                                     `json:"previousProjectVersion"`
	RestoredProjectVersion int64                                     `json:"restoredProjectVersion"`
	RestoredAt             time.Time                                 `json:"restoredAt"`
}

// RestoreMySQLScyllaProject changes the single approved project name in the
// original ScyllaDB keyspace or independently verifies the committed result.
// It requires separate source-auditor and restore credentials, both MySQL
// writer fences and the exact earlier authorization and post-write audit.
func RestoreMySQLScyllaProject(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword, restorerPassword string,
	original, returned *sql.DB, handoff MySQLScyllaHandoffIntent, intent MySQLScyllaProjectRestoreIntent, apply bool,
) (MySQLScyllaProjectRestoreReceipt, error) {
	var zero, result MySQLScyllaProjectRestoreReceipt
	if err := validateMySQLScyllaReturnIntent(candidate, handoff, intent.Return); err != nil {
		return zero, err
	}
	if !validScyllaProjectRestoreIntent(candidate, handoff, intent) ||
		auditorPassword == "" || (restorerPassword != "") != apply || original == nil || returned == nil {
		return zero, errors.New("ScyllaDB project restore requires distinct bound accounts, authorization and independent post-write audit")
	}
	cfg := candidate.Administrator
	cfg.Username, cfg.Password = intent.Return.ScyllaAuditor, auditorPassword
	auditor, err := OpenConnection(ctx, cfg)
	if err != nil {
		return zero, err
	}
	defer auditor.Close()
	_, sourceCatalog := scyllaReturnBindingSnapshotVersions(intent.Return.Stage.Source.Format)
	target := mySQLScyllaTarget{candidate: candidate, admin: auditor, identity: handoff.Stage.TargetIdentitySHA256,
		runs: versionedRunsRepo(auditor, cfg.Keyspace, sourceCatalog),
		handoff: &mySQLScyllaHandoffRoles{runtime: handoff.RuntimeRole, retiredRuntime: true, returnAuditor: intent.Return.ScyllaAuditor,
			returnRestorer: intent.Restorer, restorerWritable: apply}}
	if err := target.loadProjectRestoreCatalog(ctx, false, intent.Return.Stage.Source.Format); err != nil {
		return zero, err
	}
	if err := target.expectMySQLScyllaReturnBinding(ctx, handoff, intent.Return, true); err != nil {
		return zero, err
	}
	var writer *gocql.Session
	if apply {
		cfg.Username, cfg.Password = intent.Restorer, restorerPassword
		writer, err = OpenConnection(ctx, cfg)
		if err != nil {
			return zero, err
		}
		defer writer.Close()
	}
	err = target.withScyllaProjectRestoreEvidence(ctx, original, returned, handoff, intent,
		func(evidence executionstorage.ScyllaMySQLRestoreProjectEvidence, recheckMySQL func(context.Context) error) error {
			var err error
			result, err = target.restoreMySQLProject(ctx, writer, intent, evidence, func(ctx context.Context) error {
				if err := recheckMySQL(ctx); err != nil {
					return err
				}
				if err := target.checkReturnAuditor(ctx); err != nil {
					return err
				}
				if writer != nil {
					return target.checkRestoreWriterGrants(ctx, writer, intent.Restorer)
				}
				return nil
			})
			return err
		})
	if err != nil {
		return zero, err
	}
	return result, nil
}

// Keep both MySQL writer fences pinned for the entire evidence callback.
func (target *mySQLScyllaTarget) withScyllaProjectRestoreEvidence(ctx context.Context, original, returned *sql.DB,
	handoff MySQLScyllaHandoffIntent, intent MySQLScyllaProjectRestoreIntent,
	consume func(executionstorage.ScyllaMySQLRestoreProjectEvidence, func(context.Context) error) error,
) error {
	return target.withRestoreOriginalBaseline(ctx, original, handoff, intent,
		func(originalUUID string, baseline []executionstorage.MySQLReverseStageRow, recheckOriginal func(context.Context) error) error {
			return executionstorage.WithScyllaMySQLRestoreProjectEvidence(ctx, returned, intent.Return, intent.AuthorizationSHA256,
				intent.AuditSHA256, originalUUID, baseline,
				func(evidence executionstorage.ScyllaMySQLRestoreProjectEvidence, recheckCandidate func(context.Context) error) error {
					return consume(evidence, func(ctx context.Context) error {
						if err := recheckOriginal(ctx); err != nil {
							return err
						}
						return recheckCandidate(ctx)
					})
				})
		})
}

func (target *mySQLScyllaTarget) withRestoreOriginalBaseline(ctx context.Context, original *sql.DB, handoff MySQLScyllaHandoffIntent,
	intent MySQLScyllaProjectRestoreIntent, consume func(string, []executionstorage.MySQLReverseStageRow, func(context.Context) error) error,
) error {
	source := intent.Return.Stage.Source
	if source.Format == executionstorage.ScyllaMySQLReverseInsightFormat {
		return target.withReportReverseSource(ctx, original, handoff, source.AuthorizationSHA256,
			func(uuid string, _ executionstorage.MySQLMongoProjectSnapshot, rows []executionstorage.MySQLReverseStageRow,
				recheck func(context.Context) error,
			) error {
				return consume(uuid, rows, recheck)
			})
	}
	return intent.withOriginalBaseline(ctx, original, handoff, consume)
}

func (intent MySQLScyllaProjectRestoreIntent) withOriginalBaseline(ctx context.Context, original *sql.DB, handoff MySQLScyllaHandoffIntent,
	consume func(string, []executionstorage.MySQLReverseStageRow, func(context.Context) error) error,
) error {
	read := executionstorage.WithMySQLMongoReverseBaselineIdentity
	version := executionstorage.MySQLMongoProjectExportVersion
	if intent.Return.Stage.Source.Format == executionstorage.ScyllaMySQLReverseNativeIssueFormat {
		read = executionstorage.WithMySQLMongoReverseBaselineWithIssueDispatch
		version = executionstorage.MySQLMongoIssueDispatchExportVersion
	}
	return read(ctx, original, handoff.sourceBinding(),
		func(uuid string, snapshot executionstorage.MySQLMongoProjectSnapshot, rows []executionstorage.MySQLReverseStageRow,
			recheck func(context.Context) error,
		) error {
			if snapshot.Plan.Version != version {
				return errors.New("ScyllaDB project restore original MySQL export does not match the sealed source format")
			}
			return consume(uuid, rows, recheck)
		})
}

func validScyllaProjectRestoreIntent(candidate MySQLScyllaCandidate, handoff MySQLScyllaHandoffIntent, intent MySQLScyllaProjectRestoreIntent) bool {
	return validMySQLHistorySHA256(intent.AuthorizationSHA256) && validMySQLHistorySHA256(intent.AuditSHA256) &&
		mySQLStageRolePattern.MatchString(intent.Restorer) && !slices.Contains([]string{candidate.Administrator.Username,
		candidate.Stager, candidate.Reader, handoff.RuntimeRole, intent.Return.ScyllaAuditor}, intent.Restorer)
}

func (target *mySQLScyllaTarget) checkRestoreBinding(intent MySQLScyllaProjectRestoreIntent, audit executionstorage.ScyllaMySQLPostWriteAudit) error {
	expectedBinding, err := hashMySQLScyllaReport(target.returnBinding.binding)
	if err != nil || audit.SourceBindingSHA256 != expectedBinding || audit.Binding != intent.Return.Binding() ||
		audit.AuditSHA256 != intent.AuditSHA256 || audit.AuthorizationSHA256 != intent.AuthorizationSHA256 ||
		audit.NativeSnapshotSHA256 != target.returnBinding.binding.NativeSnapshotSHA256 || !audit.ProjectNameChanged ||
		audit.CandidateProjectName == nil {
		return errors.New("ScyllaDB project restore found a different sealed source, candidate or audited name delta")
	}
	return nil
}

func (target *mySQLScyllaTarget) restoreMySQLProject(ctx context.Context, writer *gocql.Session, intent MySQLScyllaProjectRestoreIntent,
	evidence executionstorage.ScyllaMySQLRestoreProjectEvidence, recheck func(context.Context) error,
) (MySQLScyllaProjectRestoreReceipt, error) {
	var zero MySQLScyllaProjectRestoreReceipt
	audit := evidence.Audit
	if err := target.checkRestoreBinding(intent, audit); err != nil {
		return zero, err
	}
	projectID := audit.Binding.Source.ProjectID
	tables, err := reverseSourceTablesForCatalog(target.restoreCatalog.sourceCatalog)
	if err != nil {
		return zero, err
	}
	prepared, err := target.readRestoreRecord(ctx, scyllaRestorePrepareScope)
	if err != nil {
		return zero, err
	}
	final, err := target.readRestoreRecord(ctx, scyllaRestoreCommitScope)
	if err != nil {
		return zero, err
	}
	if len(final) != 0 && !bytes.Equal(prepared, final) {
		return zero, errors.New("ScyllaDB project restore has a committed receipt without its exact preparation")
	}
	if writer == nil && len(final) == 0 {
		return zero, errors.New("ScyllaDB project restore has no committed receipt for independent verification")
	}
	repo := ProjectsRepo{session: target.runs.session, projects: qualifiedTable(target.candidate.Administrator.Keyspace, projectTable)}
	if _, found, err := repo.readRecord(ctx, projectID, true); err != nil || !found {
		return zero, errors.New("ScyllaDB project restore could not resolve the exact project partition")
	}
	before := ScyllaMySQLReverseNativeRow(evidence.NativeProject)
	candidateReceipt := MySQLScyllaProjectRestoreReceipt{}
	if len(prepared) != 0 {
		if json.Unmarshal(prepared, &candidateReceipt) != nil || candidateReceipt.RestoredAt.IsZero() {
			return zero, errors.New("ScyllaDB project restore has invalid immutable preparation")
		}
	} else {
		var now time.Time
		if err := target.admin.QueryWithContext(ctx, "SELECT toTimestamp(now()) FROM system.local WHERE key='local'").
			Consistency(gocql.One).Scan(&now); err != nil || now.IsZero() || before.number("updated_at") == math.MaxInt64 {
			return zero, errors.New("ScyllaDB project restore could not pin a newer project authority clock")
		}
		candidateReceipt.RestoredAt = time.UnixMilli(max(now.UnixMilli(), before.number("updated_at")+1)).UTC()
	}
	result, image, err := target.buildProjectRestoreReceipt(intent, evidence, candidateReceipt.RestoredAt)
	if err != nil {
		return zero, err
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return zero, err
	}
	if len(prepared) != 0 && !bytes.Equal(raw, prepared) {
		return zero, errors.New("ScyllaDB project restore is already prepared for a different audited change")
	}

	target.restoreRecords = map[string][]byte{scyllaRestorePrepareScope: prepared, scyllaRestoreCommitScope: final}
	after, err := target.verifyRestoreNativeSnapshot(ctx, projectID, audit.NativeSnapshotSHA256, tables, image)
	if err != nil {
		return zero, err
	}
	if len(final) != 0 {
		if !after {
			return zero, errors.New("ScyllaDB project restore committed receipt differs from the native project readback")
		}
		return result, recheck(ctx)
	}
	if writer == nil || len(prepared) == 0 && after {
		return zero, errors.New("ScyllaDB project restore found a changed project without exact durable preparation")
	}
	if err := recheck(ctx); err != nil {
		return zero, err
	}
	db := catalogDB{session: writer, keyspace: target.candidate.Administrator.Keyspace}
	if len(prepared) == 0 {
		if err := target.writeRestoreRecord(ctx, db, scyllaRestorePrepareScope, raw); err != nil {
			return zero, err
		}
		target.restoreRecords[scyllaRestorePrepareScope] = raw
	}
	if !after {
		if err := recheck(ctx); err != nil {
			return zero, err
		}
		if err := target.applyRestoreProject(ctx, db, &repo, projectID, image); err != nil {
			return zero, err
		}
	}
	after, err = target.verifyRestoreNativeSnapshot(ctx, projectID, audit.NativeSnapshotSHA256, tables, image)
	if err != nil {
		return zero, err
	}
	if !after {
		return zero, errors.New("ScyllaDB project restore did not read back the committed project name")
	}
	if err := recheck(ctx); err != nil {
		return zero, err
	}
	if err := target.writeRestoreRecord(ctx, db, scyllaRestoreCommitScope, raw); err != nil {
		return zero, err
	}
	target.restoreRecords[scyllaRestoreCommitScope] = raw
	if after, err := target.verifyRestoreNativeSnapshot(ctx, projectID, audit.NativeSnapshotSHA256, tables, image); err != nil || !after {
		return zero, errors.New("ScyllaDB project restore could not verify the project and committed receipt together")
	}
	return result, recheck(ctx)
}

// Callers must validate the audit with checkRestoreBinding before building the receipt.
func (target *mySQLScyllaTarget) buildProjectRestoreReceipt(intent MySQLScyllaProjectRestoreIntent,
	evidence executionstorage.ScyllaMySQLRestoreProjectEvidence, restoredAt time.Time,
) (MySQLScyllaProjectRestoreReceipt, scyllaRestoreProjectImage, error) {
	audit := evidence.Audit
	projectID := audit.Binding.Source.ProjectID
	before := ScyllaMySQLReverseNativeRow(evidence.NativeProject)
	image, err := buildScyllaRestoreProjectImage(before, projectID, audit.BaselineProjectName, *audit.CandidateProjectName,
		audit.AuditSHA256, restoredAt.UnixMilli())
	if err != nil {
		return MySQLScyllaProjectRestoreReceipt{}, scyllaRestoreProjectImage{}, err
	}
	result := MySQLScyllaProjectRestoreReceipt{Kind: "scylladb-mysql-post-write-project-restored", Version: 1, Binding: audit.Binding,
		AuthorizationSHA256: audit.AuthorizationSHA256, AuditSHA256: audit.AuditSHA256, SourceBindingSHA256: audit.SourceBindingSHA256,
		NativeSnapshotSHA256: audit.NativeSnapshotSHA256, CandidateTypedSHA256: audit.CandidateTypedSHA256, RunnerHistorySHA256: audit.RunnerHistorySHA256,
		RestoreReleaseSHA256: target.restoreCatalog.record.digest, RestoreJournalID: target.restoreCatalog.tableID,
		Restorer: intent.Restorer, RestoredName: *audit.CandidateProjectName, PreviousProjectSHA256: image.projectDigest(false),
		RestoredProjectSHA256: image.projectDigest(true), PreviousProjectVersion: image.previousVersion(),
		RestoredProjectVersion: image.previousVersion() + 1, RestoredAt: image.restoredAt()}
	return result, image, nil
}

func (target *mySQLScyllaTarget) verifyRestoreNativeSnapshot(ctx context.Context, project, snapshot string, tables []catalogTable,
	image scyllaRestoreProjectImage,
) (bool, error) {
	names := make([]string, len(tables))
	for i, table := range tables {
		names[i] = table.name
	}
	if err := target.checkProjectRestoreSnapshotOffline(ctx, project, names); err != nil {
		return false, err
	}
	var lastState int
	for range 2 {
		state := 0
		digest, err := target.digestReverseSnapshotForFormat(ctx, target.restoreCatalog.sourceCatalog, target.restoreCatalog.sourceFormat,
			tables, func(table string, columns []string, cells []reverseSourceCell) error {
				if table != projectTable {
					return nil
				}
				if state != 0 || !slices.Equal(columns, image.old.Columns) || len(cells) != len(image.old.Cells) {
					return errors.New("ScyllaDB project restore encountered project coordinates outside its exact archived row")
				}
				same := func(expected [][]byte) bool {
					for i, cell := range cells {
						if (cell.data == nil) != (expected[i] == nil) || !bytes.Equal(cell.data, expected[i]) {
							return false
						}
					}
					return true
				}
				switch {
				case same(image.old.Cells):
					state = 1
				case same(image.new.Cells):
					state = 2
					for i := range cells {
						cells[i].data = image.old.Cells[i]
					}
				default:
					return errors.New("ScyllaDB project restore found a project that differs from both the exact before-image and restored row")
				}
				return nil
			})
		if err != nil {
			return false, err
		}
		if state == 0 || lastState != 0 && lastState != state || digest.digest != snapshot {
			return false, errors.New("ScyllaDB project restore found data outside the exact sealed native history")
		}
		lastState = state
	}
	if err := target.checkProjectRestoreSnapshotOffline(ctx, project, names); err != nil {
		return false, err
	}
	return lastState == 2, nil
}

func (target *mySQLScyllaTarget) readRestoreRecord(ctx context.Context, scope string) ([]byte, error) {
	var raw []byte
	err := target.runs.query(ctx, "SELECT receipt FROM "+target.restoreJournalTable()+" WHERE scope=?", scope).
		Consistency(gocql.LocalSerial).Scan(&raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil, nil
	}
	if err != nil || len(raw) == 0 || len(raw) > maxRunGraphBytes {
		return nil, errors.New("ScyllaDB project restore could not read its exact immutable record")
	}
	return raw, nil
}

func (target *mySQLScyllaTarget) writeRestoreRecord(ctx context.Context, db catalogDB, scope string, raw []byte) error {
	_, writeErr := db.catalogLWT(ctx, "INSERT INTO "+target.restoreJournalTable()+" (scope,receipt) VALUES (?,?) IF NOT EXISTS", scope, raw)
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
	defer cancel()
	stored, err := target.readRestoreRecord(check, scope)
	if err != nil || len(stored) == 0 {
		if writeErr != nil {
			return ErrRunCommitUnknown
		}
		return errors.New("ScyllaDB project restore could not independently confirm its immutable record")
	}
	if !bytes.Equal(stored, raw) {
		return errors.New("ScyllaDB project restore is already bound to a different durable change")
	}
	return nil
}

func (target *mySQLScyllaTarget) applyRestoreProject(ctx context.Context, db catalogDB, repo *ProjectsRepo, project string, image scyllaRestoreProjectImage) error {
	var oldOperation gocql.UUID
	copy(oldOperation[:], image.old.cell("operation_id"))
	statement := "UPDATE " + repo.projects + ` SET settings=?,project_version=?,operation_id=?,updated_at=?
		WHERE project_id=? IF project_version=? AND roster_version=? AND operation_id=? AND updated_at=? AND settings=?`
	_, writeErr := db.catalogLWT(ctx, statement, image.new.cell("settings"), image.previousVersion()+1, image.op, image.restoredAt(), project,
		image.previousVersion(), image.old.number("roster_version"), oldOperation,
		time.UnixMilli(image.old.number("updated_at")).UTC(), image.old.cell("settings"))
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
	defer cancel()
	stored, found, err := repo.readRecord(check, project, true)
	if err == nil && found && stored.version == image.previousVersion()+1 && stored.operation == image.op &&
		stored.updated.Equal(image.restoredAt()) && bytes.Equal(stored.settings, image.new.cell("settings")) {
		return nil
	}
	if writeErr != nil {
		return ErrProjectCommitUnknown
	}
	return errors.New("ScyllaDB project restore compare-and-set lost its original authority")
}

func (target *mySQLScyllaTarget) checkRestoreWriterGrants(ctx context.Context, writer *gocql.Session, role string) error {
	quoted := `"` + role + `"`
	memberships := writer.QueryWithContext(ctx, "LIST ROLES OF "+quoted).Iter()
	for row := map[string]any{}; memberships.MapScan(row); row = map[string]any{} {
		if name, _ := row["role"].(string); name != role {
			return errors.Join(errors.New("ScyllaDB project restore login inherits a role"), memberships.Close())
		}
	}
	if err := memberships.Close(); err != nil {
		return errors.New("ScyllaDB project restore could not verify its exact role inheritance")
	}
	keyspace := target.candidate.Administrator.Keyspace
	want := map[[2]string]bool{}
	for _, table := range []string{projectTable, scyllaProjectRestoreTable} {
		resource := "<table " + keyspace + "." + table + ">"
		want[[2]string{resource, "SELECT"}] = true
		want[[2]string{resource, "MODIFY"}] = true
	}
	grants := writer.QueryWithContext(ctx, "LIST ALL PERMISSIONS OF "+quoted).Iter()
	for row := map[string]any{}; grants.MapScan(row); row = map[string]any{} {
		grantee, _ := row["role"].(string)
		resource, _ := row["resource"].(string)
		permission, _ := row["permission"].(string)
		key := [2]string{resource, permission}
		if grantee != role || !want[key] {
			return errors.Join(errors.New("ScyllaDB project restore login has privileges outside the two exact relations"), grants.Close())
		}
		delete(want, key)
	}
	if err := grants.Close(); err != nil || len(want) != 0 {
		return errors.New("ScyllaDB project restore login lacks its exact project and receipt grants")
	}
	return nil
}
