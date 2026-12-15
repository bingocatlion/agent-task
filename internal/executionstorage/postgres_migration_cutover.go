// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode/utf8"
)

type MySQLPostgresCutoverAction string

const (
	PrepareMySQLPostgresCutover  MySQLPostgresCutoverAction = "migration-prepare-activation"
	ActivateMySQLPostgresCutover MySQLPostgresCutoverAction = "migration-activate"
	AbortMySQLPostgresCutover    MySQLPostgresCutoverAction = "migration-abort"
)

type MySQLPostgresCutover struct {
	MySQLPostgresMigrationBatch
	RuntimeRole string
}

func (intent MySQLPostgresCutover) Validate() error {
	if err := intent.MySQLPostgresMigrationBatch.Validate(); err != nil {
		return err
	}
	if intent.RuntimeRole == "" || len(intent.RuntimeRole) > 63 || !utf8.ValidString(intent.RuntimeRole) ||
		strings.TrimSpace(intent.RuntimeRole) != intent.RuntimeRole || strings.ContainsAny(intent.RuntimeRole, "\x00\r\n\t") {
		return errors.New("migration cutover requires the exact PostgreSQL login via -db-cutover-runtime-role")
	}
	return nil
}

type MySQLPostgresCutoverReceipt struct {
	Kind                   string     `json:"kind"`
	Version                int        `json:"version"`
	BatchID                string     `json:"batchId"`
	ProjectID              string     `json:"projectId"`
	SourceSHA256           string     `json:"sourceSha256"`
	TargetSHA256           string     `json:"targetSha256"`
	SourceIdentitySHA256   string     `json:"sourceIdentitySha256"`
	TargetAnchorsSHA256    string     `json:"targetAnchorsSha256"`
	RuntimeRole            string     `json:"runtimeRole"`
	State                  string     `json:"state"`
	PreparedAt             time.Time  `json:"preparedAt"`
	DecidedAt              *time.Time `json:"decidedAt,omitempty"`
	TargetWriterAuthorized bool       `json:"targetWriterAuthorized"`
}

type postgresCutoverRecord struct {
	MySQLPostgresCutoverReceipt
	roleOID int64
}

// ApplyMySQLPostgresCutover keeps connection grants and source maintenance
// settings under the operator's control. Once authorized, target writes may
// have occurred even when the copied rows still match their original digest.
func ApplyMySQLPostgresCutover(ctx context.Context, target *sql.DB, action MySQLPostgresCutoverAction,
	intent MySQLPostgresCutover, openSource func(context.Context) (*sql.DB, error),
	checkCatalog func(context.Context, *sql.Tx) error,
) (MySQLPostgresCutoverReceipt, error) {
	var zero MySQLPostgresCutoverReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	if action != PrepareMySQLPostgresCutover && action != ActivateMySQLPostgresCutover && action != AbortMySQLPostgresCutover {
		return zero, errors.New("unknown PostgreSQL migration cutover action")
	}

	// Resolve known outcomes before checking the maintenance fence. For an
	// activation retry the runtime may already be online and MySQL unavailable.
	probe, err := beginPostgresMigrationBatch(ctx, target, postgresMigrationTxMode{readOnly: true, cutover: true}, checkCatalog)
	if err != nil {
		return zero, err
	}
	record, _, replay, err := postgresCutoverRequest(ctx, probe, action, intent)
	if err != nil || replay {
		defer probe.Rollback()
		if err != nil {
			return zero, err
		}
		if err := probe.Commit(); err != nil {
			return zero, postgresMigrationStageError("close PostgreSQL cutover receipt read", err)
		}
		return record.MySQLPostgresCutoverReceipt, nil
	}
	probe.Rollback()

	tx, err := beginPostgresMigrationBatch(ctx, target, postgresMigrationTxMode{cutover: true}, checkCatalog)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	record, staged, replay, err := postgresCutoverRequest(ctx, tx, action, intent)
	if err != nil {
		return zero, err
	}
	if replay {
		if err := tx.Commit(); err != nil {
			return zero, postgresMigrationStageError("close PostgreSQL cutover receipt read", err)
		}
		return record.MySQLPostgresCutoverReceipt, nil
	}
	if action != AbortMySQLPostgresCutover {
		if openSource == nil {
			return zero, errors.New("preparing or authorizing PostgreSQL cutover requires the original fenced MySQL source")
		}
		source, err := openSource(ctx)
		if err != nil {
			return zero, err
		}
		if source == nil || source == target {
			return zero, errors.New("PostgreSQL migration cutover requires a distinct MySQL source")
		}
		defer source.Close()
		fence, err := lockMySQLMigrationSource(ctx, source)
		if err != nil {
			return zero, err
		}
		defer unlockMySQLMigrationSource(fence)
		if err := verifyPostgresCutoverSnapshots(ctx, tx, fence, staged); err != nil {
			return zero, err
		}
		oid, err := checkPostgresCutoverRuntimeRole(ctx, tx, intent.RuntimeRole)
		if err != nil {
			return zero, err
		}
		if action == ActivateMySQLPostgresCutover && oid != record.roleOID {
			return zero, errors.New("PostgreSQL cutover runtime role identity changed since preparation")
		}
		record.roleOID = oid
		if err := checkDurableMySQLCutoverFence(ctx, fence); err != nil {
			return zero, err
		}
	}
	if err := checkPostgresMigrationTargetFence(ctx, tx); err != nil {
		return zero, err
	}
	if err := recordPostgresCutover(ctx, tx, action, &record); err != nil {
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		return zero, postgresMigrationStageError("commit PostgreSQL migration cutover; retry the exact action to reconcile the outcome", err)
	}
	return record.MySQLPostgresCutoverReceipt, nil
}

func postgresCutoverRequest(ctx context.Context, tx *sql.Tx, action MySQLPostgresCutoverAction, intent MySQLPostgresCutover) (
	postgresCutoverRecord, postgresMigrationBatchRecord, bool, error,
) {
	var record postgresCutoverRecord
	staged, found, err := readPostgresMigrationBatch(ctx, tx, intent.MySQLPostgresMigrationBatch)
	if err != nil {
		return record, staged, false, err
	}
	if !found {
		return record, staged, false, errors.New("PostgreSQL cutover requires the exact committed staging batch")
	}
	if !staged.sourceIdentity.Valid || !staged.anchorSHA256.Valid {
		return record, staged, false, errors.New("the staged batch lacks current cutover provenance; its existing verification remains available")
	}
	record.MySQLPostgresCutoverReceipt = MySQLPostgresCutoverReceipt{
		Kind: "mysql-postgres-migration-cutover", Version: 1, BatchID: staged.BatchID, ProjectID: staged.ProjectID,
		SourceSHA256: staged.SourceSHA256, TargetSHA256: staged.TargetSHA256, RuntimeRole: intent.RuntimeRole,
		SourceIdentitySHA256: staged.sourceIdentity.String, TargetAnchorsSHA256: staged.anchorSHA256.String,
	}
	var existingBatch, existingRole string
	var decided sql.NullTime
	var targetMatches bool
	err = tx.QueryRowContext(ctx, `SELECT batch_id, runtime_role, runtime_role_oid::bigint, state, prepared_at, decided_at,
		target_database = current_database() AND EXISTS (SELECT 1 FROM pg_catalog.pg_database
			WHERE datname = current_database() AND oid = target_database_oid)
		FROM mantis_execution.execution_migration_cutover WHERE singleton`).
		Scan(&existingBatch, &existingRole, &record.roleOID, &record.State, &record.PreparedAt, &decided, &targetMatches)
	if errors.Is(err, sql.ErrNoRows) {
		if action != PrepareMySQLPostgresCutover {
			return record, staged, false, errors.New("PostgreSQL cutover requires a prepared activation journal")
		}
		return record, staged, false, nil
	}
	if err != nil {
		return record, staged, false, postgresMigrationStageError("read PostgreSQL migration cutover journal", err)
	}
	if !targetMatches {
		return record, staged, false, errors.New("PostgreSQL cutover journal belongs to a different target database")
	}
	if existingBatch != intent.BatchID || existingRole != intent.RuntimeRole {
		return record, staged, false, errors.New("PostgreSQL cutover batch or runtime role conflicts with the existing journal")
	}
	record.PreparedAt = record.PreparedAt.UTC()
	if decided.Valid {
		at := decided.Time.UTC()
		record.DecidedAt = &at
	}
	record.TargetWriterAuthorized = record.State == "activated"
	switch record.State {
	case "prepared":
		return record, staged, action == PrepareMySQLPostgresCutover, nil
	case "activated":
		if action == ActivateMySQLPostgresCutover {
			return record, staged, true, nil
		}
		return record, staged, false, errors.New("PostgreSQL target was authorized to write; restore the source only through a verified reverse migration")
	case "aborted":
		if action == AbortMySQLPostgresCutover {
			return record, staged, true, nil
		}
		return record, staged, false, errors.New("PostgreSQL migration cutover was aborted")
	default:
		return record, staged, false, errors.New("PostgreSQL migration cutover journal has an invalid state")
	}
}

func recordPostgresCutover(ctx context.Context, tx *sql.Tx, action MySQLPostgresCutoverAction, record *postgresCutoverRecord) error {
	if action == PrepareMySQLPostgresCutover {
		err := tx.QueryRowContext(ctx, `INSERT INTO mantis_execution.execution_migration_cutover
			(batch_id, runtime_role, runtime_role_oid, target_database, target_database_oid, state)
			SELECT $1, $2, $3::bigint::oid, d.datname, d.oid, 'prepared'
			FROM pg_catalog.pg_database d WHERE d.datname = current_database() RETURNING prepared_at`, record.BatchID, record.RuntimeRole, record.roleOID).
			Scan(&record.PreparedAt)
		if err != nil {
			return postgresMigrationStageError("record prepared PostgreSQL migration cutover", err)
		}
		record.PreparedAt = record.PreparedAt.UTC()
		record.State = "prepared"
		return nil
	}
	state := "activated"
	if action == AbortMySQLPostgresCutover {
		state = "aborted"
	}
	var decided time.Time
	err := tx.QueryRowContext(ctx, `UPDATE mantis_execution.execution_migration_cutover
		SET state = $2, decided_at = clock_timestamp() WHERE singleton AND batch_id = $1 AND state = 'prepared'
		RETURNING decided_at`, record.BatchID, state).Scan(&decided)
	if err != nil {
		return postgresMigrationStageError("record final PostgreSQL migration cutover decision", err)
	}
	decided = decided.UTC()
	record.DecidedAt = &decided
	record.State = state
	record.TargetWriterAuthorized = state == "activated"
	return nil
}
