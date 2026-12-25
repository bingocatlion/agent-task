// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

const mysqlMongoHandoffSourceTable = "execution_mongodb_handoff_source_v1"

// MySQLMongoHandoffSource binds a whole frozen MySQL instance to a single
// candidate. The DBA installs one binding before applying the durable freeze.
// A second MongoDB candidate cannot use the same frozen source for a decision.
type MySQLMongoHandoffSource struct {
	ProjectID       string
	BatchID         string
	IdentitySHA256  string
	ExportSHA256    string
	CandidateSHA256 string
}

// WithMySQLMongoHandoffSource holds the global MySQL read lock until the
// consumer returns from candidate commit. An abort still verifies the pinned
// source and its binding, even if data outside the supported scope exists.
func WithMySQLMongoHandoffSource(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource, authorize bool,
	consume func(MySQLMongoProjectSnapshot, func(context.Context) error) error,
) error {
	return withMySQLMongoHandoffSource(ctx, source, intent, authorize, false, false, nil, nil,
		func(_ *sql.Conn, snapshot MySQLMongoProjectSnapshot, checkFence func(context.Context) error) error {
			return consume(snapshot, checkFence)
		})
}

func WithMySQLMongoHandoffSourceWithIssueDispatch(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource, authorize bool,
	consume func(MySQLMongoProjectSnapshot, func(context.Context) error) error,
) error {
	return WithMySQLMongoHandoffSourceWithHistory(ctx, source, intent, authorize, nil, consume)
}

// MySQLMongoHandoffHistory reads the history options from the authenticated
// target receipt after the original source lock and binding are established.
type MySQLMongoHandoffHistory func(context.Context) (MySQLMongoOfflineHistory, error)

// WithMySQLMongoHandoffSourceWithHistory replays the approved proof with its
// original coverage. The ordinary whole-instance census still applies.
func WithMySQLMongoHandoffSourceWithHistory(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource, authorize bool,
	readHistory MySQLMongoHandoffHistory, consume func(MySQLMongoProjectSnapshot, func(context.Context) error) error,
) error {
	return withMySQLMongoHandoffSource(ctx, source, intent, authorize, true, false, readHistory, nil,
		func(_ *sql.Conn, snapshot MySQLMongoProjectSnapshot, checkFence func(context.Context) error) error {
			return consume(snapshot, checkFence)
		})
}

// WithFrozenMySQLScyllaReportAbortSource replays an archived export on the
// bound frozen source without evaluating its eligibility to authorize writes.
func WithFrozenMySQLScyllaReportAbortSource(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	history MySQLMongoOfflineHistory, consume func(MySQLMongoProjectSnapshot, func(context.Context) error) error,
) error {
	return withMySQLMongoHandoffSource(ctx, source, intent, false, true, true, nil, nil,
		func(conn *sql.Conn, _ MySQLMongoProjectSnapshot, checkFence func(context.Context) error) error {
			snapshot, err := readMySQLMongoProjectSnapshotWithHistory(ctx, conn, intent.ProjectID, true, history)
			if err != nil {
				return err
			}
			if snapshot.Plan.SourceSHA256 != intent.ExportSHA256 {
				return errors.New("MySQL report archive differs from the bound frozen export")
			}
			return consume(snapshot, checkFence)
		})
}

// WithScyllaReportCutoverBaseline verifies the complete frozen source scope
// and binds the original reversible SQL rows to the exact archived handoff.
// Approval and abort share the same bound source decision lock.
func WithScyllaReportCutoverBaseline(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	history MySQLMongoOfflineHistory, approved MySQLMongoFrozenInsightCoverage,
	consume func(MySQLMongoProjectSnapshot, string, func(context.Context) error) error,
) error {
	return WithScyllaReportReverseBaseline(ctx, source, intent, history, approved,
		func(_ string, snapshot MySQLMongoProjectSnapshot, _ []MySQLReverseStageRow, digest string, checkFence func(context.Context) error) error {
			return consume(snapshot, digest, checkFence)
		})
}

// WithScyllaReportReverseBaseline makes the exact execution rows available to
// the reverse projector. Report delivery rows remain in the original snapshot.
func WithScyllaReportReverseBaseline(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	history MySQLMongoOfflineHistory, approved MySQLMongoFrozenInsightCoverage,
	consume func(string, MySQLMongoProjectSnapshot, []MySQLReverseStageRow, string, func(context.Context) error) error,
) error {
	var roster []MySQLMongoFrozenInsightSource
	coverage := &mysqlMongoHandoffInsightCoverage{approved: approved, roster: &roster}
	return withMySQLMongoHandoffSource(ctx, source, intent, true, true, true,
		func(context.Context) (MySQLMongoOfflineHistory, error) { return history, nil }, coverage,
		func(conn *sql.Conn, snapshot MySQLMongoProjectSnapshot, checkFence func(context.Context) error) error {
			if snapshot.Plan.Version != MySQLMongoIssueDispatchExportVersion {
				return errors.New("ScyllaDB report cutover preflight requires the complete v2 Issue dispatch export")
			}
			if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
				return errors.New("ScyllaDB report cutover preflight requires the pinned original MySQL release")
			}
			var uuid string
			if err := conn.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid").Scan(&uuid); err != nil || !mysqlReverseServerUUID.MatchString(uuid) {
				return errors.New("ScyllaDB report reverse cannot read the bound original MySQL server identity")
			}
			rows, err := readMySQLReverseBaseline(ctx, conn)
			if err != nil {
				return err
			}
			relation := mysqlReverseRelationsFor([]reverseManifestRelation{reverseIssueDispatchManifestRelation})[0]
			attempts, err := readMySQLReverseBaselineRelation(ctx, conn, relation)
			if err != nil {
				return err
			}
			if len(attempts) != snapshot.Plan.Counts.IssueDispatchAttempts {
				return errors.New("ScyllaDB report cutover preflight Issue attempts differ from the frozen export")
			}
			rows = append(rows, attempts...)
			baseline, _, _, err := BindMySQLReverseStageRowsForFormat(MongoMySQLReverseOriginalDeliveryFormat,
				[]string{"scylladb-frozen-report-cutover-source-v1", intent.ProjectID, intent.BatchID, intent.IdentitySHA256,
					intent.ExportSHA256, intent.CandidateSHA256, approved.SourceRosterSHA}, append(slices.Clone(rows), snapshot.OriginalDeliveryRows...))
			if err != nil {
				return err
			}
			snapshot.OriginalInsightRoster = roster
			return consume(uuid, snapshot, rows, baseline, checkFence)
		})
}

// WithMySQLMongoReverseSealSource serializes the terminal reverse fence with
// Insight alias approval on the same already bound original MySQL instance.
func WithMySQLMongoReverseSealSource(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	readHistory MySQLMongoHandoffHistory, consume func(MySQLMongoProjectSnapshot, func(context.Context) error) error,
) error {
	return withMySQLMongoHandoffSource(ctx, source, intent, true, true, true, readHistory, nil,
		func(_ *sql.Conn, snapshot MySQLMongoProjectSnapshot, checkFence func(context.Context) error) error {
			return consume(snapshot, checkFence)
		})
}

// WithMySQLMongoHandoffSourceWithApprovedInsight admits the two original
// Insight tables only after their whole-source census matches independent
// approval. The caller still holds the original binding and frozen source
// lock through the target transaction.
func WithMySQLMongoHandoffSourceWithApprovedInsight(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	readHistory MySQLMongoHandoffHistory, approved MySQLMongoFrozenInsightCoverage,
	consume func(MySQLMongoProjectSnapshot, []MySQLMongoFrozenInsightSource, func(context.Context) error) error,
) error {
	return withMySQLMongoApprovedInsightSource(ctx, source, intent, readHistory, approved, "", false, consume)
}

// WithMySQLMongoInsightAliasApprovalSource rechecks the complete original
// coverage while excluding a concurrent terminal reverse fence operation.
func WithMySQLMongoInsightAliasApprovalSource(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	readHistory MySQLMongoHandoffHistory, approved MySQLMongoFrozenInsightCoverage,
	consume func(MySQLMongoProjectSnapshot, []MySQLMongoFrozenInsightSource, func(context.Context) error) error,
) error {
	return withMySQLMongoApprovedInsightSource(ctx, source, intent, readHistory, approved, "", true, consume)
}

// WithMySQLMongoInsightProvisionSource verifies the approved original
// coverage and rejects reuse of a frozen source credential. The comparison
// runs entirely on the pinned original connection.
func WithMySQLMongoInsightProvisionSource(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	readHistory MySQLMongoHandoffHistory, approved MySQLMongoFrozenInsightCoverage, targetCredentialSHA256 string,
	consume func(MySQLMongoProjectSnapshot, []MySQLMongoFrozenInsightSource, func(context.Context) error) error,
) error {
	if targetCredentialSHA256 == "" {
		return errors.New("Insight provisioning requires a separately approved target credential digest")
	}
	return withMySQLMongoApprovedInsightSource(ctx, source, intent, readHistory, approved, targetCredentialSHA256, false, consume)
}

func withMySQLMongoApprovedInsightSource(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	readHistory MySQLMongoHandoffHistory, approved MySQLMongoFrozenInsightCoverage, targetCredentialSHA256 string, terminalLock bool,
	consume func(MySQLMongoProjectSnapshot, []MySQLMongoFrozenInsightSource, func(context.Context) error) error,
) error {
	var roster []MySQLMongoFrozenInsightSource
	coverage := &mysqlMongoHandoffInsightCoverage{approved: approved, roster: &roster}
	return withMySQLMongoHandoffSource(ctx, source, intent, true, true, terminalLock, readHistory, coverage,
		func(conn *sql.Conn, snapshot MySQLMongoProjectSnapshot, checkFence func(context.Context) error) error {
			if targetCredentialSHA256 != "" {
				var reused bool
				if err := conn.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM insight_sources WHERE LOWER(token_hash) = ?)",
					targetCredentialSHA256).Scan(&reused); err != nil || reused {
					return errors.New("target Insight credential is not distinct from the frozen source credentials")
				}
			}
			return consume(snapshot, roster, checkFence)
		})
}

type mysqlMongoHandoffInsightCoverage struct {
	approved MySQLMongoFrozenInsightCoverage
	roster   *[]MySQLMongoFrozenInsightSource
}

// WithMySQLMongoReverseBaseline reads exact original SQL cells while retaining
// the single bound source and its global read lock throughout the consumer.
func WithMySQLMongoReverseBaseline(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	consume func(MySQLMongoProjectSnapshot, []MySQLReverseStageRow, func(context.Context) error) error,
) error {
	return WithMySQLMongoReverseBaselineIdentity(ctx, source, intent,
		func(_ string, snapshot MySQLMongoProjectSnapshot, rows []MySQLReverseStageRow, checkFence func(context.Context) error) error {
			return consume(snapshot, rows, checkFence)
		})
}

// WithMySQLMongoReverseBaselineIdentity binds the original server UUID read on
// the same pinned session as the frozen MySQL release rows.
func WithMySQLMongoReverseBaselineIdentity(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	consume func(string, MySQLMongoProjectSnapshot, []MySQLReverseStageRow, func(context.Context) error) error,
) error {
	return withMySQLMongoReverseBaselineIdentity(ctx, source, intent, false, consume)
}

// WithMySQLMongoReverseBaselineWithIssueDispatch also reads the settled SQL
// attempt ledger when the pinned forward source proof is the v2 export.
func WithMySQLMongoReverseBaselineWithIssueDispatch(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	consume func(string, MySQLMongoProjectSnapshot, []MySQLReverseStageRow, func(context.Context) error) error,
) error {
	return withMySQLMongoReverseBaselineIdentity(ctx, source, intent, true, consume)
}

func withMySQLMongoReverseBaselineIdentity(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource, allowLedger bool,
	consume func(string, MySQLMongoProjectSnapshot, []MySQLReverseStageRow, func(context.Context) error) error,
) error {
	return withMySQLReverseBaselineRelease(ctx, source, intent, allowLedger, false, nil, consume)
}

// WithMySQLMongoReverseBaselineWithHistory replays the authorized forward
// coverage under the same lock as the original SQL release rows.
func WithMySQLMongoReverseBaselineWithHistory(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	readHistory MySQLMongoHandoffHistory,
	consume func(string, MySQLMongoProjectSnapshot, []MySQLReverseStageRow, func(context.Context) error) error,
) error {
	return withMySQLReverseBaselineRelease(ctx, source, intent, true, false, readHistory, consume)
}

// WithScyllaCutoverOriginalBaseline requires the complete SQL release on the
// pinned source in addition to the exact forward export and source binding.
func WithScyllaCutoverOriginalBaseline(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource,
	consume func(string, MySQLMongoProjectSnapshot, []MySQLReverseStageRow, func(context.Context) error) error,
) error {
	return withMySQLReverseBaselineRelease(ctx, source, intent, true, true, nil, consume)
}

func withMySQLReverseBaselineRelease(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource, allowLedger, checkRelease bool,
	readHistory MySQLMongoHandoffHistory,
	consume func(string, MySQLMongoProjectSnapshot, []MySQLReverseStageRow, func(context.Context) error) error,
) error {
	return withMySQLMongoHandoffSource(ctx, source, intent, true, allowLedger, false, readHistory, nil,
		func(conn *sql.Conn, snapshot MySQLMongoProjectSnapshot, checkFence func(context.Context) error) error {
			if checkRelease {
				if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
					return errors.New("ScyllaDB cutover requires the pinned original MySQL release")
				}
			}
			var uuid string
			if err := conn.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid").Scan(&uuid); err != nil || !mysqlReverseServerUUID.MatchString(uuid) {
				return errors.New("could not verify the pinned original MySQL server UUID")
			}
			rows, err := readMySQLReverseBaseline(ctx, conn)
			if err != nil {
				return err
			}
			if snapshot.Plan.Version == MySQLMongoIssueDispatchExportVersion {
				relation := mysqlReverseRelationsFor([]reverseManifestRelation{reverseIssueDispatchManifestRelation})[0]
				attempts, err := readMySQLReverseBaselineRelation(ctx, conn, relation)
				if err != nil {
					return err
				}
				if len(attempts) != snapshot.Plan.Counts.IssueDispatchAttempts {
					return errors.New("frozen MySQL reverse attempt rows differ from the exact forward ledger")
				}
				rows = append(rows, attempts...)
			}
			return consume(uuid, snapshot, rows, checkFence)
		})
}

func withMySQLMongoHandoffSource(ctx context.Context, source *sql.DB, intent MySQLMongoHandoffSource, authorize, allowLedger, terminalLock bool,
	readHistory MySQLMongoHandoffHistory, insight *mysqlMongoHandoffInsightCoverage,
	consume func(*sql.Conn, MySQLMongoProjectSnapshot, func(context.Context) error) error,
) error {
	conn, checkFence, err := pinMySQLMongoSource(ctx, source, intent.IdentitySHA256)
	if err != nil {
		return err
	}
	defer unlockMySQLMigrationSource(conn)
	if err := checkMySQLMongoSourceAccount(ctx, conn); err != nil {
		return err
	}
	if err := checkMySQLMongoHandoffBinding(ctx, conn, intent); err != nil {
		return err
	}
	if terminalLock {
		var held sql.NullInt64
		if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, 10)", mysqlMongoTerminalSourceLock).Scan(&held); err != nil || !held.Valid || held.Int64 != 1 {
			return errors.New("could not acquire the bound MySQL terminal decision lock")
		}
		defer releaseMySQLMongoTerminalSourceLock(conn)
		checkFrozen := checkFence
		checkFence = func(ctx context.Context) error {
			var held bool
			if err := conn.QueryRowContext(ctx, "SELECT COALESCE(IS_USED_LOCK(?) = CONNECTION_ID(), 0)", mysqlMongoTerminalSourceLock).Scan(&held); err != nil || !held {
				return errors.New("bound MySQL terminal decision lock was lost")
			}
			return checkFrozen(ctx)
		}
	}
	var snapshot MySQLMongoProjectSnapshot
	if authorize {
		if readHistory == nil {
			snapshot, err = readMySQLMongoProjectSnapshot(ctx, conn, intent.ProjectID, allowLedger)
		} else {
			history, historyErr := readHistory(ctx)
			if historyErr != nil {
				return historyErr
			}
			snapshot, err = readMySQLMongoProjectSnapshotWithHistory(ctx, conn, intent.ProjectID, allowLedger, history)
		}
		if err != nil {
			return err
		}
		if snapshot.Plan.SourceSHA256 != intent.ExportSHA256 {
			return errors.New("MySQL export source digest changed since the offline project plan")
		}
		if snapshot.Plan.Version == MySQLMongoSettledFamilyExportVersion {
			return errors.New("MongoDB settled family stage does not authorize a live handoff")
		}
		if err := readMySQLMongoOriginalDelivery(ctx, conn, &snapshot); err != nil {
			return err
		}
		var approvedCoverage *MySQLMongoFrozenInsightCoverage
		if insight != nil {
			*insight.roster = make([]MySQLMongoFrozenInsightSource, 0)
			coverage, err := readMySQLMongoFrozenInsightCoverage(ctx, conn, snapshot.Plan, insight.roster)
			if err != nil {
				return err
			}
			if coverage != insight.approved {
				return errors.New("frozen Insight handoff differs from its independently approved source roster and executions")
			}
			approvedCoverage = &coverage
		}
		if err := checkMySQLMongoHandoffScope(ctx, conn, snapshot, approvedCoverage); err != nil {
			return err
		}
	}
	return consume(conn, snapshot, checkFence)
}

const mysqlMongoTerminalSourceLock = "mantis-mongodb-handoff-terminal-v1"

func releaseMySQLMongoTerminalSourceLock(conn *sql.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var released sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT RELEASE_LOCK(?)", mysqlMongoTerminalSourceLock).Scan(&released); err != nil || !released.Valid || released.Int64 != 1 {
		discardMySQLConnection(conn)
	}
}

func checkMySQLMongoSourceAccount(ctx context.Context, conn *sql.Conn) error {
	var database, role, mandatoryRoles string
	if err := conn.QueryRowContext(ctx, `SELECT DATABASE(), CURRENT_ROLE(), @@GLOBAL.mandatory_roles`).Scan(&database, &role, &mandatoryRoles); err != nil ||
		database == "" || role != "NONE" || mandatoryRoles != "" {
		return errors.New("MongoDB handoff requires a dedicated MySQL source reader without role inheritance")
	}
	rows, err := conn.QueryContext(ctx, "SHOW GRANTS")
	if err != nil {
		return errors.New("could not verify the MongoDB handoff source account grants")
	}
	defer rows.Close()
	var readDatabase, showDatabases bool
	for rows.Next() {
		var grant string
		if err := rows.Scan(&grant); err != nil {
			return errors.New("could not read MongoDB handoff source account grants")
		}
		privileges, object, valid := mysqlReverseGrantParts(grant)
		if !valid {
			return errors.New("MongoDB handoff source account has privileges outside its read-only scope")
		}
		switch object {
		case "*.*":
			for _, privilege := range strings.Split(privileges, ", ") {
				switch privilege {
				case "USAGE", "FLUSH_TABLES":
				case "SHOW DATABASES":
					showDatabases = true
				default:
					return errors.New("MongoDB handoff source account has privileges outside its read-only scope")
				}
			}
		case quoteMySQLReverseName(database) + ".*":
			readDatabase = privileges == "SELECT"
			if !readDatabase {
				return errors.New("MongoDB handoff source account has privileges outside its read-only scope")
			}
		case "`performance_schema`.`persisted_variables`", "`performance_schema`.`replication_applier_status`",
			"`performance_schema`.`replication_connection_configuration`":
			if privileges != "SELECT" {
				return errors.New("MongoDB handoff source account has privileges outside its read-only scope")
			}
		default:
			return errors.New("MongoDB handoff source account has privileges outside its read-only scope")
		}
	}
	if rows.Err() != nil || !readDatabase || !showDatabases {
		return errors.New("MongoDB handoff source account requires complete read-only database and database inventory visibility")
	}
	var isolated bool
	if err := conn.QueryRowContext(ctx, `SELECT NOT EXISTS (SELECT 1 FROM information_schema.SCHEMATA
		WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys') AND SCHEMA_NAME <> DATABASE())`).Scan(&isolated); err != nil || !isolated {
		return errors.New("MongoDB handoff requires a dedicated MySQL source instance")
	}
	return nil
}

func checkMySQLMongoHandoffBinding(ctx context.Context, conn *sql.Conn, intent MySQLMongoHandoffSource) error {
	var table bool
	if err := conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()
		AND TABLE_NAME = ? AND TABLE_TYPE = 'BASE TABLE' AND ENGINE = 'InnoDB')`, mysqlMongoHandoffSourceTable).Scan(&table); err != nil || !table {
		return errors.New("MongoDB handoff requires the preinstalled MySQL source binding table")
	}
	var stored MySQLMongoHandoffSource
	var slot uint8
	var count int
	err := conn.QueryRowContext(ctx, `SELECT slot, project_id, batch_id, source_identity_sha256, export_sha256, candidate_sha256,
		(SELECT COUNT(*) FROM execution_mongodb_handoff_source_v1) FROM execution_mongodb_handoff_source_v1 WHERE slot = 1`).Scan(
		&slot, &stored.ProjectID, &stored.BatchID, &stored.IdentitySHA256, &stored.ExportSHA256, &stored.CandidateSHA256, &count)
	if err != nil || slot != 1 || count != 1 || stored != intent {
		return errors.New("MySQL source binding differs from the exact MongoDB handoff intent")
	}
	return nil
}

func checkMySQLMongoHandoffScope(ctx context.Context, conn *sql.Conn, snapshot MySQLMongoProjectSnapshot,
	insight *MySQLMongoFrozenInsightCoverage,
) error {
	return checkMySQLMongoSourceScope(ctx, conn, snapshot, nil, insight)
}

func checkMySQLMongoBoundedSourceScope(ctx context.Context, conn *sql.Conn, snapshot MySQLMongoProjectSnapshot, offlineRunnerCounts map[string]int) error {
	return checkMySQLMongoSourceScope(ctx, conn, snapshot, offlineRunnerCounts, nil)
}

func checkMySQLMongoSourceScope(ctx context.Context, conn *sql.Conn, snapshot MySQLMongoProjectSnapshot, offlineRunnerCounts map[string]int,
	insight *MySQLMongoFrozenInsightCoverage,
) error {
	counts := snapshot.Plan.Counts
	covered := map[string]int{
		"projects": 1, "project_members": counts.ProjectMembers,
		"users": 0, "workflows": counts.WorkflowIDs, "definition_revisions": counts.WorkflowRevisions, "issues": 0,
		"runs": 1, "run_dispatch_keys": len(snapshot.Dispatches), "run_nodes": counts.Nodes, "run_events": counts.Events,
		"run_logs": counts.Logs, "run_telemetry": counts.Telemetry, "run_artifacts": counts.Artifacts,
		"run_artifact_blobs": 0, "run_artifact_blob_chunks": 0,
	}
	if snapshot.OriginalDeliverySHA != "" {
		covered["repositories"] = counts.MRRepositoryAnchors
		covered["mr_delivery_states"] = counts.MRHistoryRows
	}
	if insight != nil {
		covered["insight_sources"] = insight.SourceCount
		covered["insight_executions"] = insight.ExecutionCount
	}
	for _, account := range snapshot.Accounts {
		if account.Exists {
			covered["users"]++
		}
	}
	if snapshot.IssueID != "" {
		covered["issues"] = 1
	}
	var artifacts [][]MySQLMongoArtifact
	if snapshot.Plan.Version == MySQLMongoIssueDispatchExportVersion {
		covered["runs"] = counts.RootRuns
		covered["issue_dispatch_attempts"] = counts.IssueDispatchAttempts
		covered["tasks"] = counts.IssueDispatchTasks
		for _, anchor := range snapshot.IssueDispatchAnchors {
			if anchor.Exists {
				covered["issues"]++
			}
		}
		for _, root := range snapshot.Roots {
			artifacts = append(artifacts, root.Artifacts)
		}
	} else if snapshot.Plan.Version == MySQLMongoSettledFamilyExportVersion {
		covered["runs"] = counts.RootRuns + counts.ChildRuns
		covered["issues"] = len(snapshot.FamilyIssues)
		for name, count := range offlineRunnerCounts {
			covered[name] = count
		}
		for _, root := range snapshot.Roots {
			artifacts = append(artifacts, root.Artifacts)
		}
	} else {
		artifacts = [][]MySQLMongoArtifact{snapshot.Artifacts}
	}
	blobIDs := make(map[string]bool)
	for _, rootArtifacts := range artifacts {
		for _, artifact := range rootArtifacts {
			id := artifact.Header.BlobID.String
			if id != "" && !blobIDs[id] {
				blobIDs[id] = true
				covered["run_artifact_blobs"]++
				covered["run_artifact_blob_chunks"] += len(artifact.Chunks)
			}
		}
	}
	rows, err := conn.QueryContext(ctx, `SELECT TABLE_NAME, TABLE_TYPE, COALESCE(ENGINE, '') FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() ORDER BY TABLE_NAME`)
	if err != nil {
		return errors.New("could not inspect the bounded MongoDB handoff source scope")
	}
	var relations []string
	for rows.Next() {
		var name, kind, engine string
		if err := rows.Scan(&name, &kind, &engine); err != nil || kind != "BASE TABLE" || engine != "InnoDB" {
			rows.Close()
			return errors.New("MongoDB handoff source contains a view or unsupported table engine")
		}
		relations = append(relations, name)
	}
	rowsErr := rows.Err()
	rows.Close()
	if rowsErr != nil {
		return errors.New("could not read the bounded MongoDB handoff source scope")
	}
	for name := range covered {
		if !slices.Contains(relations, name) {
			return errors.New("MongoDB handoff source is missing a covered relation")
		}
	}
	// Original delivery and Insight contribute counts only after their
	// complete typed snapshots have been checked. Unsupported relations
	// keep their zero bounds.
	for _, name := range relations {
		if name == "mantis_execution_schema_history" || name == mysqlMongoHandoffSourceTable {
			continue
		}
		want := covered[name]
		var count int
		query := fmt.Sprintf("SELECT COUNT(*) FROM (SELECT 1 FROM %s LIMIT %d) AS bounded_scope", quoteMySQLReverseName(name), want+1)
		if err := conn.QueryRowContext(ctx, query).Scan(&count); err != nil {
			return errors.New("could not count the bounded MongoDB handoff source scope")
		}
		if count != want {
			return fmt.Errorf("MySQL source relation %s contains data outside the one-project MongoDB handoff", name)
		}
	}
	var unsupported bool
	if err := conn.QueryRowContext(ctx, `SELECT
		EXISTS (SELECT 1 FROM projects WHERE COALESCE(business_domain_id, '') <> '' OR COALESCE(project_key, '') <> ''
			OR COALESCE(name, '') <> '' OR COALESCE(JSON_LENGTH(JSON_REMOVE(payload, '$.id', '$.workflowId', '$.archivedAt',
			'$.sopBindings', '$.sopPlaybooks')), -1) <> 0)
		OR EXISTS (SELECT 1 FROM users WHERE COALESCE(staff_id, 0) <> 0 OR COALESCE(dept_id, 0) <> 0
			OR COALESCE(chinese_name, '') <> '' OR COALESCE(dept_name, '') <> '')
		OR (? AND EXISTS (SELECT 1 FROM issues WHERE COALESCE(title, '') <> '' OR COALESCE(status, '') <> ''
			OR COALESCE(kind, '') <> '' OR COALESCE(source, '') <> '' OR COALESCE(workflow_id, '') <> ''
			OR COALESCE(assignee_user_id, 0) <> 0 OR COALESCE(external_id, '') <> '' OR COALESCE(number, 0) <> 0
			OR COALESCE(JSON_LENGTH(JSON_REMOVE(payload, '$.id', '$.projectId')), -1) <> 0))`,
		snapshot.Plan.Version == MySQLMongoProjectExportVersion).Scan(&unsupported); err != nil || unsupported {
		return errors.New("MongoDB handoff source contains unsupported project, account or Issue business data")
	}
	return nil
}
