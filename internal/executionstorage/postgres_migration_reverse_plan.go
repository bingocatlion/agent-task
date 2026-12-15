// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
)

const postgresReverseMigrationFormat = "sha256/sql-settled-history-manifest-v1"
const postgresReverseIssueDispatchMigrationFormat = "sha256/sql-settled-history-manifest-v2"

// PostgresMySQLReversePlan inventories the current authoritative source. It
// contains identifiers and digests, not raw execution data or write authority.
type PostgresMySQLReversePlan struct {
	Kind                      string               `json:"kind"`
	Version                   int                  `json:"version"`
	Scope                     string               `json:"scope"`
	ReadOnly                  bool                 `json:"readOnly"`
	ProjectID                 string               `json:"projectId"`
	BatchID                   string               `json:"batchId"`
	RuntimeRole               string               `json:"runtimeRole"`
	OriginalSourceSHA256      string               `json:"originalSourceSha256"`
	ForwardStagedTargetSHA256 string               `json:"forwardStagedTargetSha256"`
	DigestFormat              string               `json:"digestFormat"`
	SourceSHA256              string               `json:"sourceSha256"`
	Runs                      []PostgresReverseRun `json:"runs"`
	Dispatches                []PostgresReverseKey `json:"dispatches"`
	MissingOriginalRunIDs     []string             `json:"missingOriginalRunIds"`
	Counts                    map[string]int       `json:"counts"`
	issueDispatch             issueDispatchMigrationLedger
}

type PostgresReverseRun struct {
	RunID       string `json:"runId"`
	RootRunID   string `json:"rootRunId"`
	ParentRunID string `json:"parentRunId,omitempty"`
	IssueID     string `json:"issueId,omitempty"`
	TaskID      string `json:"taskId,omitempty"`
	WorkflowID  string `json:"workflowId"`
	Status      string `json:"status"`
	Revision    int64  `json:"revision"`
	Origin      string `json:"origin"`
}

type PostgresReverseKey struct {
	KeySHA256   string `json:"keySha256"`
	RunID       string `json:"runId,omitempty"`
	Disposition string `json:"disposition"`
}

// PlanPostgresMySQLReverse reads an exact activated PostgreSQL database on
// a dedicated read-only login. DBA maintenance and stopped service are the
// operational boundary around the source ACL and session checks.
func PlanPostgresMySQLReverse(ctx context.Context, source *sql.DB, intent MySQLPostgresCutover,
	checkCatalog func(context.Context, *sql.Tx) error,
) (PostgresMySQLReversePlan, error) {
	var plan PostgresMySQLReversePlan
	err := withPostgresReverseSnapshot(ctx, source, intent, checkCatalog, func(tx *sql.Tx, staged postgresMigrationBatchRecord, activated postgresCutoverRecord) error {
		var err error
		plan, err = collectPostgresReversePlan(ctx, tx, staged, activated.RuntimeRole, false)
		return err
	})
	if err != nil {
		return PostgresMySQLReversePlan{}, err
	}
	return plan, nil
}

func withPostgresReverseSnapshot(ctx context.Context, source *sql.DB, intent MySQLPostgresCutover,
	checkCatalog func(context.Context, *sql.Tx) error,
	consume func(*sql.Tx, postgresMigrationBatchRecord, postgresCutoverRecord) error,
) error {
	return withPostgresReverseSnapshotCheck(ctx, source, intent, checkCatalog, consume, nil)
}

func withPostgresReverseSnapshotCheck(ctx context.Context, source *sql.DB, intent MySQLPostgresCutover,
	checkCatalog func(context.Context, *sql.Tx) error,
	consume func(*sql.Tx, postgresMigrationBatchRecord, postgresCutoverRecord) error,
	checkFinal func(*sql.Tx) error,
) error {
	if err := intent.Validate(); err != nil {
		return err
	}
	if source == nil {
		return errors.New("PostgreSQL reverse requires a dedicated export connection")
	}
	conn, err := source.Conn(ctx)
	if err != nil {
		return postgresMigrationStageError("open pinned PostgreSQL reverse export connection", err)
	}
	defer conn.Close()
	tx, err := beginPostgresMigrationBatchConnection(ctx, conn, postgresMigrationTxMode{readOnly: true}, checkCatalog)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := checkPostgresReverseReader(ctx, tx); err != nil {
		return err
	}
	if err := checkPostgresMigrationTargetFence(ctx, tx); err != nil {
		return fmt.Errorf("PostgreSQL reverse source is not offline: %w", err)
	}
	activated, staged, replay, err := postgresCutoverRequest(ctx, tx, ActivateMySQLPostgresCutover, intent)
	if err != nil {
		return err
	}
	if !replay || !activated.TargetWriterAuthorized {
		return errors.New("PostgreSQL reverse source requires an activated migration journal")
	}
	var originalRuntime bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r
		WHERE r.rolname = $1 AND r.oid::bigint = $2 AND NOT r.rolsuper)`, intent.RuntimeRole, activated.roleOID).Scan(&originalRuntime); err != nil {
		return postgresMigrationStageError("verify original PostgreSQL reverse runtime identity", err)
	}
	if !originalRuntime {
		return errors.New("PostgreSQL reverse source runtime identity differs from the activated journal")
	}
	if err := checkPostgresReverseClosure(ctx, tx, staged); err != nil {
		return err
	}
	if err := consume(tx, staged, activated); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return postgresMigrationStageError("close read-only PostgreSQL reverse snapshot", err)
	}
	// Recheck current grants after leaving the export snapshot. REPEATABLE READ
	// alone can keep a previously revoked CONNECT grant invisible here.
	final, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted, ReadOnly: true})
	if err != nil {
		return postgresMigrationStageError("open final PostgreSQL reverse fence check", err)
	}
	defer final.Rollback()
	if err := checkPostgresMigrationTargetFence(ctx, final); err != nil {
		return fmt.Errorf("PostgreSQL reverse source stopped being offline: %w", err)
	}
	if checkFinal != nil {
		if err := checkFinal(final); err != nil {
			return err
		}
	}
	if err := final.Commit(); err != nil {
		return postgresMigrationStageError("close final PostgreSQL reverse fence check", err)
	}
	return nil
}

func checkPostgresReverseReader(ctx context.Context, tx *sql.Tx) error {
	var readOnly bool
	err := tx.QueryRowContext(ctx, `SELECT current_setting('transaction_read_only') = 'on'
		AND session_user = current_user
		AND NOT EXISTS (
			SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'mantis_execution' AND (
				(c.relkind IN ('r', 'p', 'v', 'm', 'f') AND
					(has_any_column_privilege(c.oid, 'INSERT,UPDATE,REFERENCES') OR has_table_privilege(c.oid, 'DELETE,TRUNCATE,TRIGGER')))
				OR (c.relkind = 'S' AND has_sequence_privilege(c.oid, 'USAGE,UPDATE'))
			)
		)`).Scan(&readOnly)
	if err != nil {
		return postgresMigrationStageError("verify PostgreSQL reverse export reader", err)
	}
	if !readOnly {
		return errors.New("PostgreSQL reverse requires a dedicated SELECT-only export login")
	}
	return nil
}

func collectPostgresReversePlan(ctx context.Context, tx *sql.Tx, staged postgresMigrationBatchRecord, runtimeRole string, stage bool) (PostgresMySQLReversePlan, error) {
	plan := PostgresMySQLReversePlan{
		Kind: "postgres-mysql-migration-reverse-plan", Version: 1, Scope: "settled-project-execution-history",
		ReadOnly: true, ProjectID: staged.ProjectID, BatchID: staged.BatchID, RuntimeRole: runtimeRole,
		OriginalSourceSHA256: staged.SourceSHA256, ForwardStagedTargetSHA256: staged.TargetSHA256,
		DigestFormat: postgresReverseMigrationFormat, Counts: make(map[string]int), MissingOriginalRunIDs: []string{},
	}
	ledger, err := readPostgresIssueDispatchMigrationLedger(ctx, tx, staged.ProjectID)
	if err != nil {
		return plan, err
	}
	if err := validatePostgresReverseIssueDispatch(staged, ledger); err != nil {
		return plan, err
	}
	plan.issueDispatch = ledger
	if !ledger.empty() {
		plan.DigestFormat = postgresReverseIssueDispatchMigrationFormat
	}
	if stage {
		if err := checkPostgresReverseStageCoverage(ctx, tx, plan.DigestFormat); err != nil {
			return plan, err
		}
	}
	runs, err := readPostgresReverseRuns(ctx, tx, staged.ProjectID)
	if err != nil {
		return plan, err
	}
	if err := verifyPostgresReverseFamilies(ctx, tx, runs); err != nil {
		return plan, err
	}
	if err := verifyPostgresReverseTasks(ctx, tx, staged.ProjectID, runs, ledger); err != nil {
		return plan, err
	}
	stagedIDs := make(map[string]bool, len(staged.runIDs))
	for _, id := range staged.runIDs {
		stagedIDs[id] = true
		if runs[id] == nil {
			plan.MissingOriginalRunIDs = append(plan.MissingOriginalRunIDs, id)
		}
	}
	slices.Sort(plan.MissingOriginalRunIDs)
	plan.Runs = make([]PostgresReverseRun, 0, len(runs))
	for _, run := range runs {
		run.Origin = "postgres-origin"
		if stagedIDs[run.RunID] {
			run.Origin = "forward-stage"
		}
		plan.Runs = append(plan.Runs, run.PostgresReverseRun)
	}
	slices.SortFunc(plan.Runs, func(a, b PostgresReverseRun) int {
		if a.RunID == b.RunID {
			return 0
		}
		if a.RunID < b.RunID {
			return -1
		}
		return 1
	})
	plan.Dispatches, err = readPostgresReverseDispatches(ctx, tx, staged.ProjectID, runs)
	if err != nil {
		return plan, err
	}
	plan.SourceSHA256, err = hashPostgresReverseRows(ctx, tx, &plan, stage)
	return plan, err
}
