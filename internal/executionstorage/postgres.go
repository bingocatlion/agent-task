// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

const postgresSchema = "mantis_execution"

// Uses a distinct key from the Hub's PostgreSQL schema lock.
const postgresMigrationLock int64 = 0x4d616e7469731001

func ConnectPostgres(ctx context.Context, dsn string) (*sql.DB, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("execution PostgreSQL DSN is required")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil || config.Database == "" {
		return nil, errors.New("execution PostgreSQL requires a valid DSN with a database name")
	}
	if config.TLSConfig == nil || config.TLSConfig.InsecureSkipVerify || config.TLSConfig.ServerName == "" {
		return nil, errors.New("execution PostgreSQL requires certificate and host verification (sslmode=verify-full)")
	}
	for _, fallback := range config.Fallbacks {
		if fallback.TLSConfig == nil || fallback.TLSConfig.InsecureSkipVerify || fallback.TLSConfig.ServerName == "" {
			return nil, errors.New("execution PostgreSQL requires verified TLS on every fallback host")
		}
	}
	config.RuntimeParams["search_path"] = postgresSchema + ", pg_temp"
	if config.ConnectTimeout == 0 {
		config.ConnectTimeout = 5 * time.Second
	}
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(30 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("execution PostgreSQL connection failed; check the DSN, database permissions and TLS settings")
	}
	return db, nil
}

func postgresPlan() ([]migration, error) {
	return loadPlan(migrations.ExecutionPostgres, "postgres")
}

// AuditPostgres reads the ledger and validates a complete catalog in the same
// transaction. The shared lock prevents observation of an in-flight upgrade.
func AuditPostgres(ctx context.Context, db *sql.DB, check func(context.Context, *sql.Tx) error) (Audit, error) {
	steps, err := postgresPlan()
	if err != nil {
		return Audit{}, err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted, ReadOnly: true})
	if err != nil {
		return newSQLAudit("postgres", steps), err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock_shared($1)", postgresMigrationLock); err != nil {
		return newSQLAudit("postgres", steps), err
	}
	status, err := inspectPostgres(ctx, tx, steps)
	if err == nil && len(status.Pending) == 0 {
		err = check(ctx, tx)
	}
	return status, err
}

// ApplyPostgres applies versioned release SQL and records the successful batch
// atomically. A failed or interrupted upgrade rolls back the SQL and ledger.
func ApplyPostgres(ctx context.Context, db *sql.DB, initialize bool, check func(context.Context, *sql.Tx) error) (Audit, error) {
	steps, err := postgresPlan()
	if err != nil {
		return Audit{}, err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return newSQLAudit("postgres", steps), err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", postgresMigrationLock); err != nil {
		return newSQLAudit("postgres", steps), err
	}
	status, err := inspectPostgres(ctx, tx, steps)
	if err != nil {
		return status, err
	}
	if status.Version == 0 && !initialize {
		return status, errors.New("execution PostgreSQL upgrade requires an initialized schema; run -db-action init")
	}
	if len(status.Pending) == 0 {
		return status, check(ctx, tx)
	}
	batch := rand.Text()
	for _, step := range steps[status.Version:] {
		if _, err := tx.ExecContext(ctx, step.sql); err != nil {
			return status, fmt.Errorf("apply execution PostgreSQL migration %s batch %s: %w", step.Filename, batch, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO mantis_execution.mantis_execution_schema_history
			(version, filename, sha256, batch_id, applied_at) VALUES ($1, $2, $3, $4, clock_timestamp())`,
			step.Version, step.Filename, step.SHA256, batch); err != nil {
			return status, fmt.Errorf("record execution PostgreSQL migration %s batch %s: %w", step.Filename, batch, err)
		}
	}
	if err := check(ctx, tx); err != nil {
		return status, fmt.Errorf("verify execution PostgreSQL migration batch %s: %w", batch, err)
	}
	verified, err := inspectPostgres(ctx, tx, steps)
	if err != nil {
		return status, err
	}
	if err := tx.Commit(); err != nil {
		return status, fmt.Errorf("commit execution PostgreSQL migration batch %s: %w", batch, err)
	}
	return verified, nil
}

func inspectPostgres(ctx context.Context, tx *sql.Tx, steps []migration) (Audit, error) {
	status := newSQLAudit("postgres", steps)
	var hasSchema, hasLedger bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regnamespace('mantis_execution') IS NOT NULL,
		to_regclass('mantis_execution.mantis_execution_schema_history') IS NOT NULL`).Scan(&hasSchema, &hasLedger); err != nil {
		return status, err
	}
	if !hasSchema {
		return status, nil
	}
	if !hasLedger {
		return status, errors.New("execution PostgreSQL schema exists without a release ledger")
	}
	rows, err := tx.QueryContext(ctx, `SELECT version, filename, sha256, batch_id, applied_at
		FROM mantis_execution.mantis_execution_schema_history ORDER BY version`)
	if err != nil {
		return status, err
	}
	defer rows.Close()
	for rows.Next() {
		var record Migration
		var appliedAt time.Time
		if err := rows.Scan(&record.Version, &record.Filename, &record.SHA256, &record.BatchID, &appliedAt); err != nil {
			return status, err
		}
		n := status.Version
		if n >= len(steps) || record.Version != n+1 || record.Filename != steps[n].Filename ||
			record.SHA256 != steps[n].SHA256 || record.BatchID == "" || appliedAt.IsZero() {
			return status, fmt.Errorf("execution PostgreSQL schema audit failed at version %d (batch %s)", record.Version, record.BatchID)
		}
		record.Applied = appliedAt.UTC().Format(time.RFC3339Nano)
		status.History = append(status.History, record)
		status.Version = record.Version
		status.Pending = status.Pending[1:]
	}
	if err := rows.Err(); err != nil {
		return status, err
	}
	if len(status.History) == 0 {
		return status, errors.New("execution PostgreSQL release ledger is empty")
	}
	return status, nil
}
