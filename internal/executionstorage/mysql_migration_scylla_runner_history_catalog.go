// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/migrations"
)

const (
	scyllaMySQLRunnerHistoryVersion = 54
	scyllaMySQLRunnerHistoryLedger  = "execution_scylladb_runner_history_schema"
)

// ScyllaMySQLRunnerHistoryCatalogReceipt binds the optional schema to one
// independently verified candidate stage.
type ScyllaMySQLRunnerHistoryCatalogReceipt struct {
	Kind                    string    `json:"kind"`
	Version                 int       `json:"version"`
	CandidateIdentitySHA256 string    `json:"candidateIdentitySha256"`
	VerifiedStageSHA256     string    `json:"verifiedStageSha256"`
	ReleaseSHA256           string    `json:"releaseSha256"`
	AppliedAt               time.Time `json:"appliedAt"`
}

func ApplyScyllaMySQLRunnerHistoryCatalog(ctx context.Context, db *sql.DB, intent ScyllaMySQLReverseCandidateIntent,
	verifiedStageSHA string,
) (ScyllaMySQLRunnerHistoryCatalogReceipt, error) {
	receipt, err := applyScyllaMySQLRunnerHistoryCatalog(ctx, db, intent, verifiedStageSHA)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func applyScyllaMySQLRunnerHistoryCatalog(ctx context.Context, db *sql.DB, intent ScyllaMySQLReverseCandidateIntent,
	verifiedStageSHA string,
) (ScyllaMySQLRunnerHistoryCatalogReceipt, error) {
	var zero ScyllaMySQLRunnerHistoryCatalogReceipt
	if err := intent.validateReconciliation(); err != nil {
		return zero, err
	}
	if db == nil || !migrationDigestPattern.MatchString(verifiedStageSHA) {
		return zero, errors.New("ScyllaDB Runner history catalog requires an independently verified MySQL candidate stage receipt")
	}
	conn, unlock, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, err
	}
	defer unlock()
	var account string
	if err := conn.QueryRowContext(ctx, `SELECT CURRENT_USER()`).Scan(&account); err != nil {
		return zero, err
	}
	if account == intent.Candidate.WriterAccount || account == intent.Candidate.ReaderAccount {
		return zero, errors.New("ScyllaDB Runner history catalog requires the separate MySQL maintenance account")
	}
	if err := checkMySQLReverseCandidateMaintenance(ctx, conn, intent.Candidate, account, true); err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLCandidateIsolation(ctx, conn); err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return zero, err
	}

	existing, err := prepareScyllaMySQLRunnerHistoryCatalog(ctx, conn, intent, verifiedStageSHA)
	if err != nil || existing.Kind != "" {
		return existing, err
	}
	if err := applyScyllaMySQLRunnerHistoryDDL(ctx, conn); err != nil {
		return zero, err
	}

	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	if err := checkMySQLReverseCandidateMaintenance(ctx, tx, intent.Candidate, account, true); err != nil {
		return zero, err
	}
	stage, err := checkScyllaMySQLRunnerHistoryStage(ctx, tx, intent, verifiedStageSHA)
	if err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLRunnerHistoryCatalogShape(ctx, tx); err != nil {
		return zero, err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+scyllaMySQLRunnerHistoryLedger+
		" (version,release_sha256,stage_sha256,applied_at) VALUES (?,?,?,UTC_TIMESTAMP(6))",
		scyllaMySQLRunnerHistoryVersion, mysqlReverseHash(migrations.ExecutionMySQLScyllaRunnerHistoryRelease), verifiedStageSHA); err != nil {
		return zero, err
	}
	receipt, err := readScyllaMySQLRunnerHistoryCatalog(ctx, tx, stage, false)
	if err != nil {
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		return zero, err
	}
	return receipt, nil
}

func prepareScyllaMySQLRunnerHistoryCatalog(ctx context.Context, conn *sql.Conn, intent ScyllaMySQLReverseCandidateIntent,
	verifiedStageSHA string,
) (ScyllaMySQLRunnerHistoryCatalogReceipt, error) {
	var zero ScyllaMySQLRunnerHistoryCatalogReceipt
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	stage, err := checkScyllaMySQLRunnerHistoryStage(ctx, tx, intent, verifiedStageSHA)
	if err != nil {
		return zero, err
	}
	receipt, err := readScyllaMySQLRunnerHistoryCatalog(ctx, tx, stage, true)
	if err != nil {
		return zero, err
	}
	return receipt, tx.Commit()
}

func checkScyllaMySQLRunnerHistoryStage(ctx context.Context, tx *sql.Tx, intent ScyllaMySQLReverseCandidateIntent,
	verifiedStageSHA string,
) (ScyllaMySQLReverseCandidateReceipt, error) {
	if err := checkScyllaMySQLReverseCatalogForIntent(ctx, tx, intent); err != nil {
		return ScyllaMySQLReverseCandidateReceipt{}, err
	}
	stage, found, err := readScyllaMySQLCandidateReceipt(ctx, tx)
	if err != nil {
		return stage, err
	}
	digest, err := mysqlReverseReceiptSHA256(stage)
	if err != nil || !found || digest != verifiedStageSHA {
		return stage, errors.New("ScyllaDB Runner history catalog does not match the independently verified candidate stage receipt")
	}
	return stage, verifyScyllaMySQLCandidateContent(ctx, tx, intent, stage)
}

func applyScyllaMySQLRunnerHistoryDDL(ctx context.Context, conn *sql.Conn) error {
	for _, statement := range strings.Split(migrations.ExecutionMySQLScyllaRunnerHistoryRelease, ";") {
		if statement = strings.TrimSpace(statement); statement == "" {
			continue
		}
		if strings.HasPrefix(statement, "ALTER TABLE runner_task_events ADD COLUMN ts_exact_utc ") {
			var present bool
			if err := conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.COLUMNS
				WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='runner_task_events' AND COLUMN_NAME='ts_exact_utc')`).Scan(&present); err != nil {
				return err
			}
			if present {
				continue
			}
		}
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}

func readScyllaMySQLRunnerHistoryCatalog(ctx context.Context, tx *sql.Tx, stage ScyllaMySQLReverseCandidateReceipt,
	allowIncomplete bool,
) (ScyllaMySQLRunnerHistoryCatalogReceipt, error) {
	var receipt ScyllaMySQLRunnerHistoryCatalogReceipt
	var ledger, exactClock bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.TABLES
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?), EXISTS (SELECT 1 FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='runner_task_events' AND COLUMN_NAME='ts_exact_utc')`,
		scyllaMySQLRunnerHistoryLedger).Scan(&ledger, &exactClock); err != nil {
		return receipt, err
	}
	if !ledger {
		if exactClock {
			return receipt, errors.New("ScyllaDB Runner history catalog has exact timestamps without release evidence")
		}
		return receipt, nil
	}
	rows, err := tx.QueryContext(ctx, "SELECT version,release_sha256,stage_sha256,applied_at FROM "+scyllaMySQLRunnerHistoryLedger+" LIMIT 2")
	if err != nil {
		return receipt, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil || allowIncomplete {
			return receipt, err
		}
		return receipt, errors.New("ScyllaDB Runner history catalog has no completed release evidence")
	}
	if err := rows.Scan(&receipt.Version, &receipt.ReleaseSHA256, &receipt.VerifiedStageSHA256, &receipt.AppliedAt); err != nil {
		return receipt, err
	}
	verifiedStageSHA, err := mysqlReverseReceiptSHA256(stage)
	if err != nil || rows.Next() || receipt.Version != scyllaMySQLRunnerHistoryVersion || receipt.AppliedAt.IsZero() ||
		receipt.ReleaseSHA256 != mysqlReverseHash(migrations.ExecutionMySQLScyllaRunnerHistoryRelease) || receipt.VerifiedStageSHA256 != verifiedStageSHA {
		return receipt, errors.New("ScyllaDB Runner history catalog release evidence differs from the exact candidate stage")
	}
	if err := rows.Err(); err != nil {
		return receipt, err
	}
	rows.Close()
	if err := checkScyllaMySQLRunnerHistoryCatalogShape(ctx, tx); err != nil {
		return receipt, err
	}
	receipt.Kind = "scylladb-mysql-runner-history-catalog"
	receipt.CandidateIdentitySHA256 = stage.CandidateIdentitySHA256
	return receipt, nil
}

func checkScyllaMySQLRunnerHistoryCatalogShape(ctx context.Context, tx *sql.Tx) error {
	type column struct{ relation, name, sqlType, collation, nullable string }
	const binaryIdentity = "utf8mb4_0900_bin"
	columns := []column{
		{"runners", "id", "varchar(191)", binaryIdentity, "NO"},
		{"runner_tasks", "id", "varchar(191)", binaryIdentity, "NO"},
		{"runner_tasks", "runner_id", "varchar(191)", binaryIdentity, "YES"},
		{"runner_tasks", "lease_owner", "varchar(191)", binaryIdentity, "YES"},
		{"runner_task_events", "task_id", "varchar(191)", binaryIdentity, "NO"},
		{"runner_task_events", "type", "varchar(64)", binaryIdentity, "YES"},
		{"runner_task_events", "data", "mediumtext", binaryIdentity, "YES"},
		{"runner_task_events", "ts_exact_utc", "varchar(30)", "ascii_bin", "YES"},
		{"user_runner_prefs", "default_runner_id", "varchar(191)", binaryIdentity, "YES"},
		{"user_project_runner_prefs", "default_runner_id", "varchar(191)", binaryIdentity, "NO"},
		{"runners", "session_expires_at", "datetime(6)", "", "YES"},
		{"runners", "last_seen_at", "datetime(6)", "", "YES"},
		{"runners", "created_at", "datetime(6)", "", "YES"},
		{"runners", "updated_at", "datetime(6)", "", "YES"},
		{"runner_tasks", "lease_until", "datetime(6)", "", "YES"},
		{"runner_tasks", "created_at", "datetime(6)", "", "YES"},
		{"runner_tasks", "updated_at", "datetime(6)", "", "YES"},
		{"runner_task_events", "ts", "datetime(6)", "", "YES"},
		{scyllaMySQLRunnerHistoryLedger, "version", "int unsigned", "", "NO"},
		{scyllaMySQLRunnerHistoryLedger, "release_sha256", "char(64)", "ascii_bin", "NO"},
		{scyllaMySQLRunnerHistoryLedger, "stage_sha256", "char(64)", "ascii_bin", "NO"},
		{scyllaMySQLRunnerHistoryLedger, "applied_at", "datetime(6)", "", "NO"},
	}
	for _, want := range columns {
		var valid bool
		if err := tx.QueryRowContext(ctx, `SELECT COLUMN_TYPE=? AND COALESCE(COLLATION_NAME,'')=? AND IS_NULLABLE=? AND EXTRA=''
			FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME=?`,
			want.sqlType, want.collation, want.nullable, want.relation, want.name).Scan(&valid); err != nil || !valid {
			return fmt.Errorf("ScyllaDB Runner history catalog column %s.%s differs from its audited definition", want.relation, want.name)
		}
	}
	var noAutomaticClock bool
	if err := tx.QueryRowContext(ctx, `SELECT COLUMN_DEFAULT IS NULL FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='runner_task_events' AND COLUMN_NAME='ts_exact_utc'`).
		Scan(&noAutomaticClock); err != nil || !noAutomaticClock {
		return errors.New("ScyllaDB Runner history catalog requires the exact timestamp to default to NULL")
	}
	for _, key := range []struct{ table, index, columns string }{
		{"runners", "PRIMARY", "id"},
		{"runner_tasks", "PRIMARY", "id"},
		{"runner_tasks", "idx_runner_tasks_runner", "runner_id"},
		{"runner_task_events", "PRIMARY", "task_id,seq"},
		{"user_project_runner_prefs", "idx_user_project_runner_prefs_runner", "default_runner_id"},
		{scyllaMySQLRunnerHistoryLedger, "PRIMARY", "version"},
	} {
		var columns sql.NullString
		var full bool
		if err := tx.QueryRowContext(ctx, `SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX),
			COALESCE(SUM(SUB_PART IS NOT NULL OR IS_VISIBLE <> 'YES'),0)=0
			FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND INDEX_NAME=?`,
			key.table, key.index).Scan(&columns, &full); err != nil || !columns.Valid || columns.String != key.columns || !full {
			return fmt.Errorf("ScyllaDB Runner history catalog key %s/%s differs from its audited definition", key.table, key.index)
		}
	}
	return nil
}
