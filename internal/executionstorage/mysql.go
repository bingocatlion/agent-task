// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"agentflow/migrations"
	"github.com/go-sql-driver/mysql"
)

const mysqlLedger = "052_mantis_execution_mysql_history.sql"

// ConnectMySQL resolves connection settings for the execution database. Only
// the explicit installer can execute bundled multi-statement SQL.
func ConnectMySQL(ctx context.Context, dsn string, installer bool) (*sql.DB, error) {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		dsn = strings.TrimSpace(os.Getenv("AGENTFLOW_MYSQL_DSN"))
	}
	if dsn == "" {
		return nil, errors.New("AGENTFLOW_MYSQL_DSN 未配置：MySQL 缺少 DSN，拒绝启动")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || config.DBName == "" {
		return nil, errors.New("execution MySQL requires a valid DSN with a database name")
	}
	_, options, _ := strings.Cut(dsn[strings.LastIndexByte(dsn, '/')+1:], "?")
	if !slices.ContainsFunc(strings.Split(options, "&"), func(param string) bool {
		return strings.HasPrefix(param, "charset=")
	}) {
		collation := config.Collation
		if collation == "" {
			collation = "utf8mb4_unicode_ci"
		}
		if err := config.Apply(mysql.Charset("utf8mb4", collation)); err != nil {
			return nil, errors.New("execution MySQL character set is invalid")
		}
	}
	config.ParseTime = true
	config.MultiStatements = installer
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return nil, errors.New("execution MySQL connection settings are invalid")
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(30 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("execution MySQL ping: %w", err)
	}
	return db, nil
}

type mysqlPhase struct {
	sql   string
	check func(context.Context, *sql.Conn) (bool, error)
}

type mysqlMigration struct {
	Migration
	phases []mysqlPhase
}

func mysqlPlan() ([]mysqlMigration, error) {
	names := []string{"001_run_obs_generated_columns.sql", "042_run_artifacts_content_mediumtext.sql", "057_mantis_issue_dispatch_attempts.sql"}
	steps := make([]mysqlMigration, 0, len(names))
	for i, name := range names {
		body, err := migrations.ExecutionMySQL.ReadFile(name)
		if err != nil {
			return nil, err
		}
		step := mysqlMigration{Migration: Migration{Version: i + 1, Filename: name,
			SHA256: fmt.Sprintf("%x", sha256.Sum256(body))}}
		switch i {
		case 0:
			const logsDDL = "ALTER TABLE run_logs"
			telemetry, logs, ok := strings.Cut(string(body), logsDDL)
			if !ok || strings.Contains(logs, logsDDL) {
				return nil, errors.New("MySQL run observability migration must contain two table changes")
			}
			step.phases = []mysqlPhase{
				{telemetry, mysqlGeneratedColumn("run_telemetry", "adapter", "idx_run_telemetry_run_adapter",
					255, "coalesce(nullif(json_unquote(json_extract(payload,'$.source.adapter')),''),'unknown')")},
				{logsDDL + logs, mysqlGeneratedColumn("run_logs", "level", "idx_run_logs_run_level",
					32, "coalesce(nullif(json_unquote(json_extract(payload,'$.level')),''),'info')")},
			}
		case 1:
			step.phases = []mysqlPhase{{string(body), mysqlArtifactContent}}
		case 2:
			step.phases = []mysqlPhase{{string(body), mysqlIssueDispatchAttempts}}
		}
		steps = append(steps, step)
	}
	return steps, nil
}

func newMySQLAudit(steps []mysqlMigration) Audit {
	result := Audit{Service: "execution", Driver: "mysql", TargetVersion: len(steps), History: []Migration{}}
	for _, step := range steps {
		result.Pending = append(result.Pending, step.Migration)
	}
	return result
}

// AuditMySQL inspects release SQL history and its schema effects without
// writing. The short-lived lock keeps the result consistent during upgrades.
func AuditMySQL(ctx context.Context, db *sql.DB) (Audit, error) {
	steps, err := mysqlPlan()
	if err != nil {
		return Audit{}, err
	}
	result := newMySQLAudit(steps)
	// A second execution process can begin its read-only startup audit
	// while the first holds this lock. Allow a short, bounded wait.
	conn, release, err := lockMySQL(ctx, db, 2)
	if err != nil {
		return result, err
	}
	defer release()
	return inspectMySQL(ctx, conn, steps)
}

// ApplyMySQL prepares an empty or older execution database with the existing
// incremental catalog installer and the versioned release SQL. DDL and the
// ledger are not transactional in MySQL. A later installer can resume a
// partial step by inspecting the actual effect of each completed statement.
func ApplyMySQL(ctx context.Context, db *sql.DB, initialize bool, prepare func(context.Context, *sql.Conn) error) (Audit, error) {
	steps, err := mysqlPlan()
	if err != nil {
		return Audit{}, err
	}
	result := newMySQLAudit(steps)
	conn, release, err := lockMySQL(ctx, db, 30)
	if err != nil {
		return result, err
	}
	defer release()
	result, err = inspectMySQL(ctx, conn, steps)
	if err != nil || len(result.Pending) == 0 {
		return result, err
	}
	if !initialize {
		present, err := mysqlTableExists(ctx, conn, "projects")
		if err != nil {
			return result, err
		}
		if !present {
			return result, errors.New("execution MySQL upgrade requires an existing execution catalog; use -db-action init")
		}
	}
	ledger, err := migrations.ExecutionMySQL.ReadFile(mysqlLedger)
	if err != nil {
		return result, err
	}
	if _, err = conn.ExecContext(ctx, string(ledger)); err != nil {
		return result, fmt.Errorf("create MySQL execution schema history: %w", err)
	}
	if _, err = conn.ExecContext(ctx, `UPDATE mantis_execution_schema_history
		SET state = 'interrupted', failure = 'installer session ended' WHERE state = 'running'`); err != nil {
		return result, err
	}
	batch := rand.Text()
	for _, step := range steps[result.Version:] {
		if err := applyMySQLStep(ctx, conn, step, batch, prepare); err != nil {
			if observed, auditErr := inspectMySQL(ctx, conn, steps); auditErr == nil {
				result = observed
			}
			return result, fmt.Errorf("execution MySQL migration %s batch %s: %w", step.Filename, batch, err)
		}
	}
	return inspectMySQL(ctx, conn, steps)
}

func applyMySQLStep(ctx context.Context, conn *sql.Conn, step mysqlMigration, batch string, prepare func(context.Context, *sql.Conn) error) error {
	if _, err := conn.ExecContext(ctx, `INSERT INTO mantis_execution_schema_history
		(version, filename, sha256, batch_id, state, started_at) VALUES (?, ?, ?, ?, 'running', ?)`,
		step.Version, step.Filename, step.SHA256, batch, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return err
	}
	err := applyMySQLPhases(ctx, conn, step, prepare)
	if err != nil {
		// Keep the failure reason categorical. SQL errors can contain data.
		var mysqlErr *mysql.MySQLError
		reason := "install or verification failed"
		if errors.As(err, &mysqlErr) {
			reason = fmt.Sprintf("MySQL error %d", mysqlErr.Number)
		}
		_, saveErr := conn.ExecContext(ctx, `UPDATE mantis_execution_schema_history
			SET state = 'failed', failure = ? WHERE version = ? AND batch_id = ?`, reason, step.Version, batch)
		return errors.Join(err, saveErr)
	}
	_, err = conn.ExecContext(ctx, `UPDATE mantis_execution_schema_history SET state = 'applied', applied_at = ?
		WHERE version = ? AND batch_id = ?`, time.Now().UTC().Format(time.RFC3339Nano), step.Version, batch)
	return err
}

func applyMySQLPhases(ctx context.Context, conn *sql.Conn, step mysqlMigration, prepare func(context.Context, *sql.Conn) error) error {
	if step.Version == 1 {
		if err := prepare(ctx, conn); err != nil {
			return err
		}
	}
	for _, phase := range step.phases {
		present, err := phase.check(ctx, conn)
		if err != nil {
			return err
		}
		if !present {
			if _, err := conn.ExecContext(ctx, phase.sql); err != nil {
				return err
			}
		}
	}
	return verifyMySQLStep(ctx, conn, step)
}

func lockMySQL(ctx context.Context, db *sql.DB, timeout int) (*sql.Conn, func(), error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	var name string
	if err := conn.QueryRowContext(ctx, `SELECT SHA2(CONCAT('mantis:execution:',
		IF(@@lower_case_table_names > 0, LOWER(DATABASE()), DATABASE())), 256)`).Scan(&name); err != nil {
		conn.Close()
		return nil, nil, err
	}
	var locked sql.NullInt64
	err = conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, ?)", name, timeout).Scan(&locked)
	if err != nil || locked.Int64 != 1 {
		discardMySQLConnection(conn)
		if err != nil {
			return nil, nil, err
		}
		return nil, nil, errors.New("execution MySQL migration lock is unavailable")
	}
	return conn, func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var released sql.NullInt64
		if err := conn.QueryRowContext(cleanup, "SELECT RELEASE_LOCK(?)", name).Scan(&released); err != nil || released.Int64 != 1 {
			discardMySQLConnection(conn)
			return
		}
		conn.Close()
	}, nil
}

func discardMySQLConnection(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}

func mysqlTableExists(ctx context.Context, conn *sql.Conn, table string) (bool, error) {
	var present bool
	err := conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND TABLE_TYPE = 'BASE TABLE')`, table).Scan(&present)
	return present, err
}

func inspectMySQL(ctx context.Context, conn *sql.Conn, steps []mysqlMigration) (Audit, error) {
	status := newMySQLAudit(steps)
	present, err := mysqlTableExists(ctx, conn, "mantis_execution_schema_history")
	if err != nil || !present {
		return status, err
	}
	rows, err := conn.QueryContext(ctx, `SELECT version, filename, sha256, batch_id, state, started_at, applied_at, failure
		FROM mantis_execution_schema_history ORDER BY version, started_at, batch_id`)
	if err != nil {
		return status, err
	}
	defer rows.Close()
	for rows.Next() {
		var row MigrationAttempt
		if err := rows.Scan(&row.Version, &row.Filename, &row.SHA256, &row.BatchID, &row.State, &row.StartedAt, &row.Applied, &row.Failure); err != nil {
			return status, err
		}
		status.Attempts = append(status.Attempts, row)
		_, startErr := time.Parse(time.RFC3339Nano, row.StartedAt)
		if row.Version < 1 || row.Version > len(steps) || row.Filename != steps[row.Version-1].Filename ||
			row.SHA256 != steps[row.Version-1].SHA256 || row.BatchID == "" || startErr != nil {
			return status, fmt.Errorf("execution MySQL schema audit mismatch at SQL version %d (batch %s)", row.Version, row.BatchID)
		}
		if row.State == "applied" {
			_, endErr := time.Parse(time.RFC3339Nano, row.Applied)
			if row.Version != status.Version+1 || endErr != nil || row.Failure != "" {
				return status, fmt.Errorf("execution MySQL history is invalid at SQL version %d (batch %s)", row.Version, row.BatchID)
			}
			status.Version = row.Version
			status.History = append(status.History, row.Migration)
		} else if row.Applied != "" || (row.State != "running" && row.State != "failed" && row.State != "interrupted") {
			return status, fmt.Errorf("execution MySQL migration has invalid state at SQL version %d (batch %s)", row.Version, row.BatchID)
		}
	}
	if err := rows.Err(); err != nil {
		return status, err
	}
	rows.Close()
	status.Pending = status.Pending[status.Version:]
	for _, step := range steps[:status.Version] {
		if err := verifyMySQLStep(ctx, conn, step); err != nil {
			return status, err
		}
	}
	return status, nil
}

func verifyMySQLStep(ctx context.Context, conn *sql.Conn, step mysqlMigration) error {
	for _, phase := range step.phases {
		ok, err := phase.check(ctx, conn)
		if err != nil {
			return fmt.Errorf("verify execution MySQL SQL version %d (%s): %w", step.Version, step.Filename, err)
		}
		if !ok {
			return fmt.Errorf("execution MySQL SQL version %d (%s) did not produce its expected catalog", step.Version, step.Filename)
		}
	}
	return nil
}

func mysqlGeneratedColumn(table, column, index string, size int64, expression string) func(context.Context, *sql.Conn) (bool, error) {
	return func(ctx context.Context, conn *sql.Conn) (bool, error) {
		var dataType, extra, generated string
		var length sql.NullInt64
		err := conn.QueryRowContext(ctx, `SELECT DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, EXTRA, GENERATION_EXPRESSION
			FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?`,
			table, column).Scan(&dataType, &length, &extra, &generated)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		generated = strings.NewReplacer(" ", "", "`", "", "_utf8mb4", "", "_utf8mb3", "", "\\'", "'").
			Replace(generated)
		if dataType != "varchar" || length.Int64 != size || extra != "STORED GENERATED" || generated != expression {
			return false, fmt.Errorf("MySQL execution column %s.%s differs from the release definition", table, column)
		}
		var columns sql.NullString
		err = conn.QueryRowContext(ctx, `SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX)
			FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = ?`,
			table, index).Scan(&columns)
		if err != nil {
			return false, err
		}
		if columns.String != "run_id,"+column {
			return false, fmt.Errorf("MySQL execution index %s is missing or differs from the release definition", index)
		}
		return true, nil
	}
}

func mysqlArtifactContent(ctx context.Context, conn *sql.Conn) (bool, error) {
	var dataType string
	err := conn.QueryRowContext(ctx, `SELECT DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()
		AND TABLE_NAME = 'run_artifacts' AND COLUMN_NAME = 'content'`).Scan(&dataType)
	if err != nil {
		return false, err
	}
	switch dataType {
	case "mediumtext", "longtext":
		return true, nil
	case "text":
		return false, nil
	}
	return false, fmt.Errorf("MySQL execution artifact content has unsupported type %s", dataType)
}

func mysqlIssueDispatchAttempts(ctx context.Context, conn *sql.Conn) (bool, error) {
	const table = "issue_dispatch_attempts"
	exists, err := mysqlTableExists(ctx, conn, table)
	if err != nil || !exists {
		return exists, err
	}
	var columns int
	err = conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND IS_NULLABLE = 'NO'
		AND ((COLUMN_NAME IN ('generation', 'issue_sequence', 'actor_id') AND DATA_TYPE = 'bigint')
		  OR (COLUMN_NAME IN ('task_id', 'issue_id', 'project_id', 'workflow_id', 'state', 'run_id', 'finished_at') AND DATA_TYPE = 'varchar')
		  OR (COLUMN_NAME = 'reason' AND DATA_TYPE = 'text')
		  OR (COLUMN_NAME = 'reservation' AND DATA_TYPE = 'json'))`, table).Scan(&columns)
	if err != nil {
		return false, err
	}
	var primaryKey, sequenceKey sql.NullString
	err = conn.QueryRowContext(ctx, `SELECT
		GROUP_CONCAT(IF(INDEX_NAME = 'PRIMARY', COLUMN_NAME, NULL) ORDER BY SEQ_IN_INDEX),
		GROUP_CONCAT(IF(INDEX_NAME = 'idx_issue_dispatch_attempts_issue_sequence' AND NON_UNIQUE = 1, COLUMN_NAME, NULL) ORDER BY SEQ_IN_INDEX)
		FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?`, table).Scan(&primaryKey, &sequenceKey)
	if err != nil {
		return false, err
	}
	if columns != 12 || primaryKey.String != "task_id,generation" || sequenceKey.String != "issue_id,issue_sequence" {
		return false, errors.New("MySQL issue dispatch attempt ledger differs from the release definition")
	}
	return true, nil
}
