// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
)

// PostgresMigrationStageReceipt identifies one committed terminal root. The
// receipt does not attest to whole-project migration or activation.
type PostgresMigrationStageReceipt struct {
	ProjectID   string
	DispatchKey string
	RunID       string
	Fingerprint string
	Nodes       int
	Events      int
	Logs        int
	Telemetry   int
	Artifacts   int
}

// StageMySQLSettledRootInPostgres is an offline, in-process staging operation.
// The caller isolates both endpoints from application writers and prepares the
// destination catalog and identity/workflow anchors. This function never
// writes to MySQL or changes destination schema, grants, or activation state.
func StageMySQLSettledRootInPostgres(ctx context.Context, source, destination *sql.DB, projectID, dispatchKey string) (PostgresMigrationStageReceipt, error) {
	target, err := beginPostgresMigrationStage(ctx, source, destination)
	if err != nil {
		return PostgresMigrationStageReceipt{}, err
	}
	defer target.Rollback()
	var receipt PostgresMigrationStageReceipt
	err = WithMySQLSettledMigrationRoot(ctx, source, projectID, dispatchKey, func(root *MySQLSettledMigrationRoot) error {
		if err := verifyPostgresMigrationAnchors(ctx, target, root); err != nil {
			return err
		}
		if err := stagePostgresMigrationDispatchRoot(ctx, target, root); err != nil {
			return err
		}
		receipt = postgresMigrationRootReceipt(root)
		return nil
	})
	if err != nil {
		return PostgresMigrationStageReceipt{}, err
	}
	// The source callback includes its snapshot checks and commit. No target
	// transaction can publish data before that complete source read succeeds.
	if err := target.Commit(); err != nil {
		return PostgresMigrationStageReceipt{}, postgresMigrationStageError("commit PostgreSQL staged terminal root", err)
	}
	return receipt, nil
}

func beginPostgresMigrationStage(ctx context.Context, source, destination *sql.DB) (*sql.Tx, error) {
	return beginPostgresProjectMigration(ctx, source, destination, false)
}

func beginPostgresProjectMigration(ctx context.Context, source, destination *sql.DB, readOnly bool) (*sql.Tx, error) {
	if source == nil || destination == nil || source == destination {
		return nil, errors.New("staging requires distinct MySQL source and prepared PostgreSQL destination connections")
	}
	steps, err := postgresPlan()
	if err != nil {
		return nil, err
	}
	target, err := destination.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: readOnly})
	if err != nil {
		return nil, postgresMigrationStageError("open PostgreSQL staging transaction", err)
	}
	if _, err := target.ExecContext(ctx, `SELECT pg_catalog.pg_advisory_xact_lock_shared($1)`, postgresMigrationLock); err != nil {
		_ = target.Rollback()
		return nil, postgresMigrationStageError("lock PostgreSQL staging catalog", err)
	}
	status, err := inspectPostgres(ctx, target, steps)
	if err != nil {
		_ = target.Rollback()
		return nil, postgresMigrationStageError("check PostgreSQL staging schema history", err)
	}
	if len(status.Pending) != 0 || status.Version != status.TargetVersion {
		_ = target.Rollback()
		return nil, errors.New("PostgreSQL staging requires the complete execution release schema")
	}
	return target, nil
}

func stagePostgresMigrationDispatchRoot(ctx context.Context, target *sql.Tx, root *MySQLSettledMigrationRoot) error {
	if err := checkPostgresMigrationCollisions(ctx, target, root); err != nil {
		return err
	}
	if err := insertPostgresMigrationRoot(ctx, target, root); err != nil {
		return err
	}
	return insertPostgresMigrationDispatchReceipt(ctx, target, root.Project.ID, mysqlMigrationDispatchReceipt{
		entry: root.Dispatch, createdAt: root.DispatchCreatedAt,
	})
}

func postgresMigrationRootReceipt(root *MySQLSettledMigrationRoot) PostgresMigrationStageReceipt {
	return PostgresMigrationStageReceipt{
		ProjectID: root.Project.ID, DispatchKey: root.Dispatch.Key, RunID: root.Run.ID, Fingerprint: root.Dispatch.Fingerprint,
		Nodes: len(root.Nodes), Events: len(root.Events), Logs: root.LogCount, Telemetry: len(root.Telemetry), Artifacts: len(root.Artifacts),
	}
}

func postgresMigrationStageError(operation string, err error) error {
	var pgError *pgconn.PgError
	if errors.As(err, &pgError) {
		// PostgreSQL errors may include a rejected row or raw JSON in their
		// details. Keep the operation and SQLSTATE only.
		return fmt.Errorf("%s (PostgreSQL SQLSTATE %s)", operation, pgError.Code)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%s: %w", operation, err)
	}
	return fmt.Errorf("%s failed", operation)
}

func checkPostgresMigrationCollisions(ctx context.Context, tx *sql.Tx, root *MySQLSettledMigrationRoot) error {
	key := sql.NullString{String: root.Dispatch.Key, Valid: root.Dispatch.Run != nil}
	if err := checkPostgresMigrationRunCollisions(ctx, tx, root.Project.ID, key, root.Run.ID); err != nil {
		return err
	}
	for _, artifact := range root.Artifacts {
		var collision bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mantis_execution.run_artifacts WHERE id = $1)`, artifact.Verified.ID).Scan(&collision); err != nil {
			return postgresMigrationStageError("check PostgreSQL stage artifact collision", err)
		}
		if collision {
			return errors.New("PostgreSQL stage already contains a source artifact ID")
		}
	}
	return nil
}

func checkPostgresMigrationRunCollisions(ctx context.Context, tx *sql.Tx, projectID string, dispatchKey sql.NullString, runID string) error {
	var collision bool
	err := tx.QueryRowContext(ctx, `SELECT
		EXISTS (SELECT 1 FROM mantis_execution.runs WHERE id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.run_dispatch_keys WHERE run_id = $1 OR (project_id = $2 AND dispatch_key = $3))
		OR EXISTS (SELECT 1 FROM mantis_execution.run_nodes WHERE run_id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.run_events WHERE run_id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.run_telemetry WHERE run_id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.run_logs WHERE run_id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.run_artifacts WHERE run_id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.run_artifact_blobs WHERE run_id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.run_artifact_blob_chunks WHERE run_id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.run_evals WHERE run_id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.run_previews WHERE run_id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.run_workspace_checkpoints WHERE run_id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.run_workspace_checkpoint_chunks WHERE run_id = $1)
		OR EXISTS (SELECT 1 FROM mantis_execution.runner_tasks WHERE payload->>'runId' = $1)`, runID, projectID, dispatchKey).Scan(&collision)
	if err != nil {
		return postgresMigrationStageError("check PostgreSQL stage original run and dispatch collisions", err)
	}
	if collision {
		return errors.New("PostgreSQL stage already contains the source run, dispatch, or attached records")
	}
	return nil
}
