// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

// Only repository constructors running inside the admission callback may use
// this audit. A retained context (even WithoutCancel) cannot extend its scope.
type cutoverAuditKey struct{}
type cutoverAuditScope struct {
	lifetime context.Context
	session  *gocql.Session
	keyspace string
	audit    executionstorage.Audit
}

func cutoverRuntimeAudit(ctx context.Context, session *gocql.Session, keyspace string) (executionstorage.Audit, bool) {
	scope, ok := ctx.Value(cutoverAuditKey{}).(cutoverAuditScope)
	if !ok || session == nil || scope.session != session || scope.keyspace != keyspace ||
		scope.lifetime.Err() != nil || ctx.Err() != nil ||
		!isCutoverBusinessReportVersion(scope.audit.Version) ||
		scope.audit.TargetVersion != scope.audit.Version {
		return executionstorage.Audit{}, false
	}
	scope.audit.History = slices.Clone(scope.audit.History)
	return scope.audit, true
}

func decodeCutoverRuntimeDecision(raw []byte, digest, role, service string, catalog scyllaProjectCutoverCatalog) (MySQLScyllaCutoverDecision, error) {
	var zero, decision MySQLScyllaCutoverDecision
	if len(raw) == 0 || len(raw) > maxRunGraphBytes || json.Unmarshal(raw, &decision) != nil ||
		decision.Kind != "scylladb-mysql-runtime-cutover-authorized" || decision.Version != 1 || !decision.RuntimeWriterAuthorized ||
		service != "api" && service != "worker" || service == "api" && role != decision.Plan.APIRole ||
		service == "worker" && role != decision.Plan.WorkerRole {
		return zero, errors.New("ScyllaDB cutover requires the exact terminal authorization for this service")
	}
	encoded, err := json.Marshal(decision)
	if err != nil || !bytes.Equal(encoded, raw) || artifactDigest(append(encoded, '\n')) != digest {
		return zero, errors.New("ScyllaDB cutover authorization differs from the independently verified SHA-256")
	}
	plan := decision.Plan
	planSHA, err := hashMySQLScyllaReport(plan)
	if err != nil || plan.Kind != "scylladb-mysql-cutover-plan" || plan.Version != 1 || plan.RuntimeWriterAuthorized ||
		!validMySQLHistorySHA256(plan.NativeSnapshotSHA256) || !validMySQLHistorySHA256(plan.VerifiedDecisionSHA256) ||
		catalog.record.state != catalogApplied || catalog.record.version != scyllaProjectCutoverCatalogVersion ||
		catalog.record.batch != planSHA || plan.CutoverRelease != catalog.release || catalog.tableID == (gocql.UUID{}) ||
		decision.Installed != catalog.cutoverInstallReceipt(planSHA) {
		return zero, errors.New("ScyllaDB cutover requires the applied v29 journal for the exact verified plan")
	}
	installSHA, err := hashMySQLScyllaReport(decision.Installed)
	if err != nil || decision.VerifiedInstallSHA256 != installSHA {
		return zero, errors.New("ScyllaDB cutover installation digest differs from the authorized receipt")
	}
	return decision, nil
}

// OpenMySQLScyllaCutoverRuntime admits an ordinary writer only after independently
// checking its sealed authority. Both SQL read locks cover repo initialization
// and the first heartbeat. Ownership transfers only after the final SQL commit.
func OpenMySQLScyllaCutoverRuntime(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword, runtimeRole, runtimePassword string,
	original, returned *sql.DB, verifiedCutoverSHA256, verifiedBusinessDomainSHA256, service string, ready func(context.Context, *gocql.Session) (func(), error),
) (*gocql.Session, error) {
	if candidate.validateIdentity() != nil || candidate.Administrator.Password != "" || original == nil || returned == nil || original == returned ||
		!mySQLStageRolePattern.MatchString(auditorRole) || !mySQLStageRolePattern.MatchString(runtimeRole) || auditorRole == runtimeRole ||
		auditorPassword == "" || runtimePassword == "" || auditorPassword == runtimePassword || ready == nil ||
		!validMySQLHistorySHA256(verifiedCutoverSHA256) || verifiedBusinessDomainSHA256 != "" && !validMySQLHistorySHA256(verifiedBusinessDomainSHA256) ||
		service != "api" && service != "worker" {
		return nil, errors.New("ScyllaDB cutover requires separate runtime and auditor credentials, two frozen SQL stores and the verified authorization")
	}
	cfg := candidate.Administrator
	cfg.Username, cfg.Password = auditorRole, auditorPassword
	auditor, err := OpenConnection(ctx, cfg)
	if err != nil {
		return nil, errors.New("ScyllaDB cutover auditor connection failed")
	}
	defer auditor.Close()
	target := &mySQLScyllaTarget{candidate: candidate, admin: auditor, runs: versionedRunsRepo(auditor, cfg.Keyspace, catalogMySQLIssueDispatchVersion)}
	var catalog scyllaProjectCutoverCatalog
	var extension scyllaCutoverCatalogExtension
	if verifiedBusinessDomainSHA256 != "" {
		catalog, extension, err = target.verifyCutoverBusinessReportCatalog(ctx, verifiedCutoverSHA256, verifiedBusinessDomainSHA256)
	} else {
		catalog, err = target.loadProjectCutoverCatalog(ctx)
	}
	if err != nil {
		return nil, errors.New("ScyllaDB cutover catalog verification failed")
	}
	if err := target.requireCutoverFamilyReturnUnsealed(ctx); err != nil {
		return nil, err
	}
	evidence, err := target.loadCutoverEvidence(ctx, catalog, auditorRole, auditorPassword, verifiedCutoverSHA256, runtimeRole, service)
	if err != nil {
		return nil, err
	}
	cfg.Username, cfg.Password = runtimeRole, runtimePassword
	runtime, err := OpenConnection(ctx, cfg)
	if err != nil {
		return nil, errors.New("ScyllaDB cutover runtime connection failed")
	}
	var rollback func()
	admitted := false
	defer func() {
		if !admitted {
			defer runtime.Close()
			if rollback != nil {
				rollback()
			}
		}
	}()
	checkRoles := func(ctx context.Context) error {
		return target.checkCutoverRuntimeRoles(ctx, runtime, evidence.decision, auditorRole, service, extension.appliedVersion())
	}
	evidence.verifyReportRuns = service == "api" && extension.appliedVersion() >= scyllaCutoverNativeReportVersion
	err = target.withCutoverEvidence(ctx, original, returned, evidence, func(ctx context.Context, imports cutoverReportRunPartition, _ cutoverFrozenSQLSources, recheck func(context.Context, scyllaCutoverCatalogExtension) error) error {
		audit, err := inspectCutoverRuntimeCatalog(ctx, runtime, cfg.Keyspace, *target.cutoverCatalog, extension)
		if err != nil {
			return errors.New("ScyllaDB runtime cutover failed during runtime catalog")
		}
		if err := recheck(ctx, extension); err != nil {
			return err
		}
		rollback, err = withCutoverRuntimeAudit(ctx, runtime, cfg.Keyspace, audit, func(ctx context.Context, runtime *gocql.Session) (func(), error) {
			if evidence.verifyReportRuns {
				authority, err := newCutoverReportRunAuthority(runtime, candidate, extension, evidence, imports)
				if err != nil {
					return nil, err
				}
				ctx = context.WithValue(ctx, cutoverReportRunAuthorityKey{}, authority)
			}
			return ready(ctx, runtime)
		})
		if err != nil {
			return errors.New("ScyllaDB runtime cutover failed during repository and heartbeat initialization")
		}
		return recheck(ctx, extension)
	}, checkRoles)
	if err != nil {
		return nil, err
	}
	admitted = true
	return runtime, nil
}

type scyllaCutoverEvidence struct {
	raw              []byte
	decision         MySQLScyllaCutoverDecision
	previous         MySQLScyllaWorkerRecommissionDecision
	handoff          MySQLScyllaHandoffIntent
	activation       MySQLScyllaWorkerRecommissionIntent
	verifyReportRuns bool
}

func (target *mySQLScyllaTarget) loadCutoverEvidence(ctx context.Context, catalog scyllaProjectCutoverCatalog,
	auditorRole, auditorPassword, verifiedCutoverSHA256, runtimeRole, service string,
) (scyllaCutoverEvidence, error) {
	var zero scyllaCutoverEvidence
	raw, err := target.readCutoverDecision(ctx)
	if err != nil {
		return zero, err
	}
	decision, err := decodeCutoverRuntimeDecision(raw, verifiedCutoverSHA256, runtimeRole, service, catalog)
	if err != nil {
		return zero, err
	}
	plan := decision.Plan
	previous, handoff, activation, err := loadScyllaRecommissionStartup(ctx, target.candidate, auditorRole, auditorPassword, plan.VerifiedDecisionSHA256)
	if err != nil || validateMySQLScyllaReturnIntent(target.candidate, handoff, activation.Restore.Return) != nil {
		return zero, errors.New("ScyllaDB cutover could not verify the sealed v28 predecessor and MySQL binding")
	}
	target.identity = handoff.Stage.TargetIdentitySHA256
	target.handoff = &mySQLScyllaHandoffRoles{runtime: handoff.RuntimeRole, retiredRuntime: true, returnAuditor: auditorRole, returnRestorer: activation.Restore.Restorer}
	sourceFormat, _ := scyllaReturnBindingSnapshotVersions(activation.Restore.Return.Stage.Source.Format)
	catalog.recommission.restore.sourceFormat = sourceFormat
	target.recommission = &scyllaWorkerRecommission{catalog: catalog.recommission, decisionRole: previous.DecisionRole,
		nextWorkerRole: activation.NextWorkerRole, sourceFormat: sourceFormat}
	target.restoreCatalog, target.cutoverCatalog = &catalog.recommission.restore, &catalog
	if err := target.checkRecommissionRoleNames(previous.DecisionRole, activation.NextWorkerRole, decision.DecisionRole, plan.APIRole, plan.WorkerRole); err != nil {
		return zero, err
	}
	if err := target.expectMySQLScyllaReturnBinding(ctx, handoff, activation.Restore.Return, true); err != nil {
		return zero, errors.New("ScyllaDB cutover source binding verification failed")
	}
	return scyllaCutoverEvidence{raw: raw, decision: decision, previous: previous, handoff: handoff, activation: activation}, nil
}

type cutoverFrozenSQLSources struct {
	originalUUID, returnedUUID string
	readRetainedHistory        func(context.Context) (executionstorage.ScyllaMySQLRetainedExecutionHistory, error)
}

func (target *mySQLScyllaTarget) withCutoverEvidence(ctx context.Context, original, returned *sql.DB, evidence scyllaCutoverEvidence,
	use func(context.Context, cutoverReportRunPartition, cutoverFrozenSQLSources, func(context.Context, scyllaCutoverCatalogExtension) error) error, checkRoles func(context.Context) error,
) error {
	baseline, err := newScyllaRecommissionBaseline()
	if err != nil {
		return err
	}
	baseline.format = target.recommission.sourceFormat
	plan, previous := evidence.decision.Plan, evidence.previous
	handoff, activation := evidence.handoff, evidence.activation
	phase := "original MySQL baseline"
	var operationErr error
	err = target.withCutoverRuntimeOriginalBaseline(ctx, original, handoff, activation.Restore,
		func(uuid string, source []executionstorage.MySQLReverseStageRow, checkSource func(context.Context) error) error {
			phase = "returned MySQL archive"
			restore := activation.Restore
			return executionstorage.WithScyllaMySQLRecommissionHistoryEvidence(ctx, returned, restore.Return, restore.AuthorizationSHA256,
				restore.AuditSHA256, uuid, source, baseline.capture,
				func(returnedEvidence executionstorage.ScyllaMySQLRestoreProjectEvidence, checkReturned func(context.Context) error) error {
					phase = "sealed history"
					var imports cutoverReportRunPartition
					var reportPartition *cutoverReportRunPartition
					if evidence.verifyReportRuns {
						reportPartition = &imports
					}
					if err := target.bindCutoverRuntimeHistory(handoff, activation, previous, plan, baseline, returnedEvidence, reportPartition); err != nil {
						return err
					}
					recheck := func(ctx context.Context, extension scyllaCutoverCatalogExtension) error {
						phase = "candidate identity, roles and immutable journals"
						if err := target.checkCutoverRuntimeAuthority(ctx, evidence.raw, previous, plan, baseline, checkRoles, extension); err != nil {
							return errors.New("ScyllaDB runtime cutover failed during " + phase)
						}
						phase = "original MySQL fence"
						if err := checkSource(ctx); err != nil {
							return errors.New("ScyllaDB runtime cutover failed during " + phase)
						}
						phase = "returned MySQL fence"
						if err := checkReturned(ctx); err != nil {
							return errors.New("ScyllaDB runtime cutover failed during " + phase)
						}
						return nil
					}
					sources := cutoverFrozenSQLSources{originalUUID: uuid, returnedUUID: restore.Return.Stage.Candidate.ServerUUID,
						readRetainedHistory: returnedEvidence.ReadRetainedHistory}
					if operationErr = use(ctx, imports, sources, recheck); operationErr != nil {
						return operationErr
					}
					phase = "final MySQL read commit"
					return nil
				})
		})
	if operationErr != nil {
		return operationErr
	}
	if err != nil || ctx.Err() != nil {
		return errors.New("ScyllaDB runtime cutover failed during " + phase)
	}
	return nil
}

func (target *mySQLScyllaTarget) withCutoverRuntimeOriginalBaseline(ctx context.Context, original *sql.DB, handoff MySQLScyllaHandoffIntent,
	restore MySQLScyllaProjectRestoreIntent, consume func(string, []executionstorage.MySQLReverseStageRow, func(context.Context) error) error,
) error {
	if handoff.Stage.ReportHistory {
		return target.withRestoreOriginalBaseline(ctx, original, handoff, restore, consume)
	}
	return executionstorage.WithScyllaCutoverOriginalBaseline(ctx, original, handoff.sourceBinding(),
		func(uuid string, snapshot executionstorage.MySQLMongoProjectSnapshot, source []executionstorage.MySQLReverseStageRow, checkSource func(context.Context) error) error {
			if snapshot.Plan.Version != executionstorage.MySQLMongoIssueDispatchExportVersion {
				return errors.New("unexpected cutover source format")
			}
			return consume(uuid, source, checkSource)
		})
}

func inspectCutoverRuntimeCatalog(ctx context.Context, runtime *gocql.Session, keyspace string, catalog scyllaProjectCutoverCatalog,
	extension scyllaCutoverCatalogExtension,
) (executionstorage.Audit, error) {
	plan, err := readProjectCutoverCatalogPlan()
	if err != nil {
		return executionstorage.Audit{}, err
	}
	switch extension.target {
	case scyllaCutoverBusinessDomainVersion:
		plan, err = appendBusinessDomainCatalogRelease(plan)
	case scyllaCutoverBusinessScopeVersion:
		plan, err = readCutoverBusinessScopePlan()
	case scyllaCutoverInsightVersion:
		plan, err = readCutoverInsightPlan()
	case scyllaCutoverNativeReportVersion:
		plan, err = readCutoverBusinessReportCatalogPlan()
	case scyllaCutoverRunFamilyVersion:
		plan, err = readCutoverRunFamilyPlan()
	}
	if err != nil {
		return executionstorage.Audit{}, err
	}
	db := catalogDB{session: runtime, keyspace: keyspace}
	state, err := db.inspect(ctx, plan)
	if err != nil || state.audit.Version != len(plan) || len(state.audit.Attempts) != 0 ||
		state.audit.History[scyllaProjectCutoverCatalogVersion-1].BatchID != catalog.record.batch {
		return executionstorage.Audit{}, errors.New("runtime cannot confirm the authorized ScyllaDB release")
	}
	for _, row := range extension.records {
		if state.audit.History[row.version-1] != cutoverReportReceiptRelease(row).Release {
			return executionstorage.Audit{}, errors.New("runtime cannot confirm the authorized ScyllaDB report release")
		}
	}
	return state.audit, nil
}

func withCutoverRuntimeAudit(ctx context.Context, runtime *gocql.Session, keyspace string, audit executionstorage.Audit,
	ready func(context.Context, *gocql.Session) (func(), error),
) (func(), error) {
	lifetime, cancel := context.WithCancel(ctx)
	defer cancel()
	scope := cutoverAuditScope{lifetime, runtime, keyspace, audit}
	return ready(context.WithValue(lifetime, cutoverAuditKey{}, scope), runtime)
}

// Verify the archive against the original physical identities. After cutover
// only the immutable migration tables can be compared with their archived
// rows. Native business rows and live engine heartbeats must be free to change.
func (target *mySQLScyllaTarget) bindCutoverRuntimeHistory(handoff MySQLScyllaHandoffIntent, activation MySQLScyllaWorkerRecommissionIntent,
	previous MySQLScyllaWorkerRecommissionDecision, plan MySQLScyllaCutoverPlan, baseline *scyllaRecommissionBaseline,
	evidence executionstorage.ScyllaMySQLRestoreProjectEvidence, reportPartition *cutoverReportRunPartition,
) error {
	if err := target.checkRestoreBinding(activation.Restore, evidence.Audit); err != nil {
		return err
	}
	receipt, image, err := target.buildProjectRestoreReceipt(activation.Restore, evidence, previous.Plan.Restore.RestoredAt)
	if err != nil || receipt.RestoredAt.IsZero() {
		return errors.New("invalid cutover restore receipt")
	}
	predecessor, err := bindMySQLScyllaWorkerRecommission(handoff, receipt, activation.NextWorkerRole, activation.VerifiedRestoreSHA256)
	if err != nil {
		return err
	}
	digest, err := hashMySQLScyllaReport(predecessor)
	if err != nil || digest != activation.VerifiedPlanSHA256 ||
		target.recommission.decision(predecessor, digest) != previous {
		return errors.New("cutover predecessor differs from the exact v28 release")
	}
	var workload *MySQLScyllaRecommissionWorkload
	if plan.WorkloadRunID != "" || plan.WorkloadFingerprint != "" {
		workload = &MySQLScyllaRecommissionWorkload{RunID: plan.WorkloadRunID, Fingerprint: plan.WorkloadFingerprint}
		if err := workload.Validate(); err != nil {
			return err
		}
	}
	expected := bindMySQLScyllaCutoverPlan(previous, plan.VerifiedDecisionSHA256, plan.APIRole, plan.WorkerRole, workload,
		reverseSourceSnapshot{digest: plan.NativeSnapshotSHA256}, plan.Tables, target.cutoverCatalog.release)
	digest, err = hashMySQLScyllaReport(expected)
	if err != nil || digest != target.cutoverCatalog.record.batch {
		return errors.New("cutover plan differs from the bound MySQL identities and v28 decision")
	}
	restore, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	target.restoreRecords = map[string][]byte{scyllaRestorePrepareScope: restore, scyllaRestoreCommitScope: restore}
	ids := make(map[string]gocql.UUID)
	for _, table := range plan.Tables {
		if _, ok := baseline.shapes[table.Name]; ok {
			ids[table.Name] = table.ID
		}
	}
	if err := baseline.seal(plan.Keyspace, ids, receipt.NativeSnapshotSHA256, image); err != nil {
		return err
	}
	if reportPartition != nil {
		partition, err := baseline.cutoverReportRunPartition()
		if err != nil {
			return err
		}
		*reportPartition = partition
	}
	immutable := func(name string) bool {
		switch name {
		case catalogHistoryTable, mySQLHandoffTable, mySQLStageClaimTable, mySQLStageRowsTable,
			mySQLRunAliasTable, mySQLRunPublicationTable, mysqlIssueDispatchImportTable:
			return true
		}
		return false
	}
	baseline.tables = slices.DeleteFunc(baseline.tables, func(table catalogTable) bool { return !immutable(table.name) })
	for key := range baseline.rows {
		if !immutable(key.table) {
			delete(baseline.rows, key)
		}
	}
	return nil
}

func (target *mySQLScyllaTarget) checkCutoverRuntimeAuthority(ctx context.Context, raw []byte, previous MySQLScyllaWorkerRecommissionDecision,
	plan MySQLScyllaCutoverPlan, baseline *scyllaRecommissionBaseline, checkRoles func(context.Context) error, extension scyllaCutoverCatalogExtension,
) error {
	identity, err := target.checkIsolationWithRoles(ctx, checkRoles)
	if err != nil || identity != target.identity {
		return errors.New("cutover candidate identity or role inventory changed")
	}
	var catalog scyllaProjectCutoverCatalog
	if extension.target != 0 {
		reportPlan, planErr := readCutoverRunFamilyPlan()
		if planErr != nil {
			return planErr
		}
		var found scyllaCutoverCatalogExtension
		catalog, found, err = target.readCutoverBusinessReportState(ctx, reportPlan[:extension.target])
		if err != nil || !found.same(extension) {
			return errors.New("ScyllaDB cutover business report release changed")
		}
	} else {
		catalog, err = target.loadProjectCutoverCatalog(ctx)
	}
	if err != nil || catalog != *target.cutoverCatalog {
		return errors.New("cutover catalog changed")
	}
	current, err := target.cutoverTableInventory(ctx)
	if err != nil {
		return err
	}
	expected := plan.Tables
	if len(extension.tables) != 0 {
		expected = slices.Clone(expected)
		for _, added := range extension.tables {
			if added.ID == catalog.tableID || slices.ContainsFunc(expected, func(table MySQLScyllaCutoverTable) bool {
				return table.ID == added.ID || table.Name == added.Name
			}) {
				return errors.New("ScyllaDB cutover report tables must have distinct identities")
			}
			expected = append(expected, added)
		}
		slices.SortFunc(expected, func(a, b MySQLScyllaCutoverTable) int { return strings.Compare(a.Name, b.Name) })
		if extension.appliedVersion() < scyllaCutoverBusinessScopeVersion {
			var key string
			query := "SELECT catalog FROM " + qualifiedTable(plan.Keyspace, businessDomainTable) + " LIMIT 1"
			if err := target.runs.query(ctx, query).Consistency(gocql.LocalQuorum).Scan(&key); !errors.Is(err, gocql.ErrNotFound) {
				return errors.New("ScyllaDB cutover business domain directory is not empty before the scope catalog is applied")
			}
		}
	}
	slices.SortFunc(current, func(a, b MySQLScyllaCutoverTable) int { return strings.Compare(a.Name, b.Name) })
	if !slices.Equal(current, expected) {
		return errors.New("cutover physical table identities changed")
	}
	scan := baseline.scan()
	extensionSeen := make(map[int]bool, len(extension.records))
	_, err = target.digestReverseSnapshotForFormat(ctx, catalogMySQLIssueDispatchVersion, baseline.format,
		baseline.tables, func(table string, columns []string, cells []reverseSourceCell) error {
			if table == catalogHistoryTable {
				for _, row := range extension.records {
					release := scyllaProjectRestoreCatalog{sourceCatalog: scyllaProjectCutoverCatalogVersion, restoreVersion: row.version, record: row}
					matches, err := release.matchCatalogRow(columns, cells)
					if err != nil || matches && extensionSeen[row.version] {
						return errors.New("cutover report migration record changed")
					}
					if matches {
						extensionSeen[row.version] = true
						return nil
					}
				}
			}
			known, err := scan.match(table, columns, cells)
			if err != nil || !known {
				return errors.New("cutover migration records changed")
			}
			return nil
		})
	if err != nil {
		return err
	}
	if len(extensionSeen) != len(extension.records) {
		return errors.New("cutover report migration record missing from snapshot")
	}
	if err := scan.finish(); err != nil {
		return err
	}
	if err := target.checkRestoreJournalRows(ctx); err != nil {
		return err
	}
	predecessor, err := json.Marshal(previous)
	if err != nil {
		return err
	}
	if err := target.checkRecommissionJournal(ctx, predecessor, false); err != nil {
		return err
	}
	return target.checkCutoverDecisionJournal(ctx, raw)
}
