// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"errors"
)

// Different from the release catalog lock. Only the batch command owns this
// protocol, so its append-only receipt does not need stronger table privileges.
const postgresStageBatchLock int64 = 0x4d616e7469731002

type postgresMigrationTxMode struct {
	readOnly bool
	cutover  bool
}

func beginPostgresMigrationBatch(ctx context.Context, destination *sql.DB, mode postgresMigrationTxMode,
	checkCatalog func(context.Context, *sql.Tx) error,
) (*sql.Tx, error) {
	if destination == nil {
		return nil, errors.New("migration batch requires a PostgreSQL staging connection and release catalog check")
	}
	return beginPostgresMigrationBatchConnection(ctx, destination, mode, checkCatalog)
}

func beginPostgresMigrationBatchConnection(ctx context.Context, destination interface {
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}, mode postgresMigrationTxMode, checkCatalog func(context.Context, *sql.Tx) error) (*sql.Tx, error) {
	if checkCatalog == nil {
		return nil, errors.New("migration batch requires a PostgreSQL release catalog check")
	}
	isolation := sql.LevelReadCommitted
	if mode.readOnly {
		isolation = sql.LevelRepeatableRead
	}
	target, err := destination.BeginTx(ctx, &sql.TxOptions{Isolation: isolation, ReadOnly: mode.readOnly})
	if err != nil {
		return nil, postgresMigrationStageError("open PostgreSQL migration batch", err)
	}
	if err := preparePostgresMigrationBatch(ctx, target, mode, checkCatalog); err != nil {
		target.Rollback()
		return nil, err
	}
	return target, nil
}

func preparePostgresMigrationBatch(ctx context.Context, target *sql.Tx, mode postgresMigrationTxMode,
	checkCatalog func(context.Context, *sql.Tx) error,
) error {
	var catalogLocked, stageLocked bool
	if err := target.QueryRowContext(ctx, "SELECT pg_catalog.pg_try_advisory_xact_lock_shared($1)", postgresMigrationLock).Scan(&catalogLocked); err != nil {
		return postgresMigrationStageError("lock PostgreSQL migration batch catalog", err)
	}
	lock := "SELECT pg_catalog.pg_try_advisory_xact_lock($1)"
	if mode.readOnly {
		lock = "SELECT pg_catalog.pg_try_advisory_xact_lock_shared($1)"
	}
	if err := target.QueryRowContext(ctx, lock, postgresStageBatchLock).Scan(&stageLocked); err != nil {
		return postgresMigrationStageError("lock PostgreSQL migration batch lane", err)
	}
	if !catalogLocked || !stageLocked {
		return errors.New("PostgreSQL migration batch is busy")
	}
	steps, err := postgresPlan()
	if err != nil {
		return err
	}
	status, err := inspectPostgres(ctx, target, steps)
	if err != nil {
		return postgresMigrationStageError("read PostgreSQL migration batch catalog history", err)
	}
	if status.Version != status.TargetVersion || len(status.Pending) != 0 {
		return errors.New("PostgreSQL migration batch requires the complete execution release schema")
	}
	if err := checkPostgresStageRole(ctx, target, mode); err != nil {
		return err
	}
	if !mode.readOnly {
		if err := checkPostgresMigrationTargetFence(ctx, target); err != nil {
			return err
		}
		// Include every relation used by the project roster, anchors, collision
		// checks, scoped counts and write paths. Read committed takes the first
		// history snapshot after the locks, so it cannot miss a drained writer.
		if _, err := target.ExecContext(ctx, `LOCK TABLE
			mantis_execution.definition_revisions, mantis_execution.generic_templates, mantis_execution.issues,
			mantis_execution.issue_dispatch_attempts,
			mantis_execution.project_members, mantis_execution.projects, mantis_execution.run_artifact_blob_chunks,
			mantis_execution.run_artifact_blobs, mantis_execution.run_artifacts, mantis_execution.run_dispatch_keys,
			mantis_execution.run_evals, mantis_execution.run_events, mantis_execution.run_logs, mantis_execution.run_nodes,
			mantis_execution.run_previews, mantis_execution.run_telemetry, mantis_execution.run_workspace_checkpoint_chunks,
			mantis_execution.run_workspace_checkpoints, mantis_execution.runner_tasks, mantis_execution.runs,
			mantis_execution.tasks, mantis_execution.users, mantis_execution.workflows IN SHARE ROW EXCLUSIVE MODE NOWAIT`); err != nil {
			return postgresMigrationStageError("fence PostgreSQL migration business tables (drain target writers and check staging LOCK grants)", err)
		}
		if _, err := target.ExecContext(ctx, "SET LOCAL synchronous_commit = on"); err != nil {
			return postgresMigrationStageError("require durable PostgreSQL migration commit", err)
		}
	}
	if _, err := target.ExecContext(ctx, "SET LOCAL row_security = off"); err != nil {
		return postgresMigrationStageError("require unfiltered PostgreSQL migration scope", err)
	}
	if err := checkCatalog(ctx, target); err != nil {
		return postgresMigrationStageError("verify PostgreSQL migration release catalog", err)
	}
	return nil
}

func checkPostgresStageRole(ctx context.Context, target *sql.Tx, mode postgresMigrationTxMode) error {
	var qualified, appendPermission, readJournal, appendJournal, updateJournal, otherJournalWrites bool
	err := target.QueryRowContext(ctx, `SELECT session_user = current_user AND r.rolcanlogin
		AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
		AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members WHERE member = r.oid OR roleid = r.oid)
		AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_database WHERE datname = current_database() AND datdba = r.oid)
		AND NOT has_schema_privilege('mantis_execution', 'CREATE')
		AND NOT has_table_privilege('mantis_execution.mantis_execution_schema_history', 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER')
		AND has_table_privilege('mantis_execution.execution_migration_batches', 'SELECT')
		AND NOT has_table_privilege('mantis_execution.execution_migration_batches', 'UPDATE,DELETE,TRUNCATE,TRIGGER'),
		has_table_privilege('mantis_execution.execution_migration_batches', 'INSERT'),
		has_table_privilege('mantis_execution.execution_migration_cutover', 'SELECT'),
		has_table_privilege('mantis_execution.execution_migration_cutover', 'INSERT'),
		has_column_privilege('mantis_execution.execution_migration_cutover', 'state', 'UPDATE')
		AND has_column_privilege('mantis_execution.execution_migration_cutover', 'decided_at', 'UPDATE'),
		has_any_column_privilege('mantis_execution.execution_migration_cutover', 'INSERT,UPDATE,REFERENCES')
		OR has_table_privilege('mantis_execution.execution_migration_cutover', 'DELETE,TRUNCATE,TRIGGER')
	FROM pg_catalog.pg_roles r WHERE r.rolname = current_user`).
		Scan(&qualified, &appendPermission, &readJournal, &appendJournal, &updateJournal, &otherJournalWrites)
	if err != nil {
		return postgresMigrationStageError("check PostgreSQL migration credentials", err)
	}
	if mode.cutover {
		if !qualified || appendPermission || !readJournal || !appendJournal || !updateJournal {
			return errors.New("PostgreSQL migration cutover requires a separate role with read-only stage receipts and restricted cutover journal privileges")
		}
		return nil
	}
	if !qualified || !mode.readOnly && (!appendPermission || !readJournal || otherJournalWrites) {
		return errors.New("PostgreSQL migration batch requires a dedicated non-owner role with read-only catalog and restricted receipt privileges")
	}
	return nil
}

func checkPostgresMigrationTargetFence(ctx context.Context, target *sql.Tx) error {
	// Normal client connections are rejected by durable CONNECT ACLs. Session
	// state confirms the DBA also drained old clients and disabled apply jobs.
	// Privileged maintenance and ACL changes remain under the operator's control.
	// An ordinary staging role can see other sessions' database and PID, but
	// PostgreSQL can mask their backend type. Treat unknown sessions as live.
	if _, err := target.ExecContext(ctx, "SELECT pg_catalog.pg_stat_clear_snapshot()"); err != nil {
		return postgresMigrationStageError("refresh PostgreSQL migration session state", err)
	}
	var isolated, quiet, durable bool
	err := target.QueryRowContext(ctx, `SELECT
		NOT EXISTS (SELECT 1 FROM pg_catalog.aclexplode(COALESCE(d.datacl, pg_catalog.acldefault('d', d.datdba)))
			WHERE grantee = 0 AND privilege_type = 'CONNECT')
		AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.rolcanlogin AND NOT r.rolsuper
			AND r.rolname <> current_user AND has_database_privilege(r.oid, d.oid, 'CONNECT')),
		NOT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity a WHERE a.datid = d.oid AND a.pid <> pg_backend_pid()
			AND COALESCE(a.backend_type, '') NOT IN ('autovacuum worker', 'walsender'))
		AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_subscription WHERE subdbid = d.oid AND subenabled),
		NOT pg_is_in_recovery() AND current_setting('fsync') = 'on'
	FROM pg_catalog.pg_database d WHERE d.datname = current_database()`).Scan(&isolated, &quiet, &durable)
	if err != nil {
		return postgresMigrationStageError("verify PostgreSQL maintenance fence", err)
	}
	if !isolated {
		return errors.New("PostgreSQL staging requires CONNECT revoked from PUBLIC and other ordinary logins")
	}
	if !quiet || !durable {
		return errors.New("PostgreSQL staging requires a drained primary with fsync enabled and logical replication disabled")
	}
	return nil
}
