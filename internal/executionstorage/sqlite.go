// SPDX-License-Identifier: GPL-3.0-only
// Package executionstorage owns execution database release migration and audit.
package executionstorage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "github.com/glebarez/go-sqlite"
)

//go:embed migrations/*.sql
var scripts embed.FS

type Migration struct {
	Version  int    `json:"version"`
	Filename string `json:"filename"`
	SHA256   string `json:"sha256"`
	BatchID  string `json:"batch_id,omitempty"`
	Applied  string `json:"applied_at,omitempty"`
}

type Audit struct {
	Service       string             `json:"service"`
	Driver        string             `json:"driver"`
	Version       int                `json:"version"`
	TargetVersion int                `json:"target_version"`
	History       []Migration        `json:"history"`
	Pending       []Migration        `json:"pending"`
	Attempts      []MigrationAttempt `json:"attempts,omitempty"`
}

type MigrationAttempt struct {
	Migration
	State     string `json:"state"`
	StartedAt string `json:"started_at"`
	Failure   string `json:"failure,omitempty"`
}

type migration struct {
	Migration
	sql string
}

func plan() ([]migration, error) {
	return loadPlan(scripts, "migrations")
}

func loadPlan(source fs.FS, dir string) ([]migration, error) {
	files, err := fs.ReadDir(source, dir)
	if err != nil {
		return nil, err
	}
	out := make([]migration, 0, len(files))
	for i, file := range files {
		version := i + 1
		if !strings.HasPrefix(file.Name(), fmt.Sprintf("%03d_", version)) {
			return nil, fmt.Errorf("execution migration %s must have version %03d", file.Name(), version)
		}
		body, err := fs.ReadFile(source, dir+"/"+file.Name())
		if err != nil {
			return nil, err
		}
		out = append(out, migration{Migration: Migration{
			Version: version, Filename: file.Name(), SHA256: fmt.Sprintf("%x", sha256.Sum256(body)),
		}, sql: string(body)})
	}
	return out, nil
}

func open(path, mode string) (*sql.DB, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("execution SQLite database path is required")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	// A file URI preserves literal spaces, '#' and '?' in storage paths.
	address := url.URL{Scheme: "file", Path: filepath.ToSlash(absolute)}
	query := url.Values{"mode": {mode}, "_pragma": {"busy_timeout(5000)", "foreign_keys(1)"}}
	if mode != "ro" {
		query.Set("_txlock", "immediate")
	}
	address.RawQuery = query.Encode()
	db, err := sql.Open("sqlite", address.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

// AuditSQLite never creates a file or changes existing schema data.
func AuditSQLite(ctx context.Context, path string) (Audit, error) {
	steps, err := plan()
	if err != nil {
		return Audit{}, err
	}
	if strings.TrimSpace(path) == "" {
		return newAudit(steps), errors.New("execution SQLite database path is required")
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return newAudit(steps), nil
	} else if err != nil {
		return newAudit(steps), err
	}
	db, err := open(path, "ro")
	if err != nil {
		return newAudit(steps), err
	}
	defer db.Close()
	return inspectDB(ctx, db, steps)
}

func inspectDB(ctx context.Context, db *sql.DB, steps []migration) (Audit, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return newAudit(steps), err
	}
	defer tx.Rollback()
	return inspect(ctx, tx, steps)
}

// MigrateSQLite applies release SQL in one serialized transaction. A crashed
// process leaves either the previous catalog and ledger or the committed pair.
func MigrateSQLite(ctx context.Context, path string) (Audit, error) {
	steps, err := plan()
	if err != nil {
		return Audit{}, err
	}
	if strings.TrimSpace(path) == "" {
		return newAudit(steps), errors.New("execution SQLite database path is required")
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err == nil {
		if err = file.Close(); err != nil {
			return newAudit(steps), err
		}
	} else if !errors.Is(err, os.ErrExist) {
		return newAudit(steps), err
	}
	db, err := open(path, "rw")
	if err != nil {
		return newAudit(steps), err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return newAudit(steps), err
	}
	defer tx.Rollback()
	status, err := inspect(ctx, tx, steps)
	if err != nil || len(status.Pending) == 0 {
		return status, err
	}
	batch := rand.Text()
	for _, step := range steps[status.Version:] {
		if _, err := tx.ExecContext(ctx, step.sql); err != nil {
			return status, fmt.Errorf("execution migration %s batch %s: %w", step.Filename, batch, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO mantis_execution_schema_history
			(version, filename, sha256, batch_id, applied_at) VALUES (?, ?, ?, ?, ?)`,
			step.Version, step.Filename, step.SHA256, batch, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
			return status, fmt.Errorf("record execution migration %s batch %s: %w", step.Filename, batch, err)
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", step.Version)); err != nil {
			return status, err
		}
	}
	if _, err := inspect(ctx, tx, steps); err != nil {
		return status, err
	}
	if err := tx.Commit(); err != nil {
		return status, fmt.Errorf("commit execution migration batch %s: %w", batch, err)
	}
	return inspectDB(ctx, db, steps)
}

// OpenSQLite admits only an audited release catalog. Desktop launchers can run
// the migration command before starting the service.
func OpenSQLite(ctx context.Context, path string) (*sql.DB, error) {
	status, err := AuditSQLite(ctx, path)
	if err != nil {
		return nil, err
	}
	if len(status.Pending) != 0 {
		return nil, fmt.Errorf("execution SQLite schema version %d, need %d; run -db-action upgrade", status.Version, status.TargetVersion)
	}
	db, err := open(path, "rw")
	if err != nil {
		return nil, err
	}
	var mode string
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode); err != nil || mode != "wal" {
		db.Close()
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("execution SQLite journal mode is %s, expected wal", mode)
	}
	return db, nil
}

func newAudit(steps []migration) Audit {
	return newSQLAudit("sqlite", steps)
}

func newSQLAudit(driver string, steps []migration) Audit {
	status := Audit{Service: "execution", Driver: driver, TargetVersion: len(steps), History: []Migration{}, Pending: []Migration{}}
	for _, step := range steps {
		status.Pending = append(status.Pending, step.Migration)
	}
	return status
}

func inspect(ctx context.Context, tx *sql.Tx, steps []migration) (Audit, error) {
	status := newAudit(steps)
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&status.Version); err != nil {
		return status, err
	}
	if status.Version < 0 || status.Version > len(steps) {
		return status, fmt.Errorf("execution schema version %d exceeds supported range 0–%d", status.Version, len(steps))
	}
	status.Pending = status.Pending[status.Version:]
	if status.Version > 0 {
		rows, err := tx.QueryContext(ctx, `SELECT version, filename, sha256, batch_id, applied_at
			FROM mantis_execution_schema_history ORDER BY version`)
		if err != nil {
			return status, err
		}
		for rows.Next() {
			var record Migration
			if err := rows.Scan(&record.Version, &record.Filename, &record.SHA256, &record.BatchID, &record.Applied); err != nil {
				rows.Close()
				return status, err
			}
			n := len(status.History)
			_, timeErr := time.Parse(time.RFC3339Nano, record.Applied)
			if n >= status.Version || record.Version != n+1 || record.Filename != steps[n].Filename ||
				record.SHA256 != steps[n].SHA256 || record.BatchID == "" || timeErr != nil {
				rows.Close()
				return status, fmt.Errorf("execution schema audit failed at version %d (batch %s)", n+1, record.BatchID)
			}
			status.History = append(status.History, record)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return status, err
		}
		rows.Close()
		if len(status.History) != status.Version {
			return status, fmt.Errorf("execution schema version %d has %d history records", status.Version, len(status.History))
		}
	}
	reference, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return status, err
	}
	defer reference.Close()
	reference.SetMaxOpenConns(1)
	for _, step := range steps[:status.Version] {
		if _, err := reference.ExecContext(ctx, step.sql); err != nil {
			return status, fmt.Errorf("validate execution migration %s: %w", step.Filename, err)
		}
	}
	expected, err := catalog(ctx, reference)
	if err != nil {
		return status, err
	}
	actual, err := catalog(ctx, tx)
	if err != nil {
		return status, err
	}
	for name, ddl := range expected {
		if actual[name] != ddl {
			return status, fmt.Errorf("execution schema version %d has missing or modified %s", status.Version, name)
		}
	}
	if len(expected) != len(actual) {
		return status, fmt.Errorf("execution schema version %d contains unrecorded objects", status.Version)
	}
	return status, nil
}

type catalogReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func catalog(ctx context.Context, db catalogReader) (map[string]string, error) {
	rows, err := db.QueryContext(ctx, `SELECT type, name, COALESCE(sql, '')
		FROM sqlite_schema WHERE substr(name, 1, 7) <> 'sqlite_'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var kind, name, ddl string
		if err := rows.Scan(&kind, &name, &ddl); err != nil {
			return nil, err
		}
		out[kind+" "+name] = ddl
	}
	return out, rows.Err()
}
