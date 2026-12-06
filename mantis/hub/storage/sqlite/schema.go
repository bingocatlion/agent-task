// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	"mantis.local/mantis/hub/migrations"
	"mantis.local/mantis/hub/storage"
)

// HistoryVersion first introduced the SQLite migration ledger.
const HistoryVersion = 3

// Schema implements the SQLite migration and release audit contract.
type Schema struct {
	db  *sql.DB
	now func() time.Time
}

func NewSchema(db *sql.DB, now func() time.Time) Schema {
	if now == nil {
		now = time.Now
	}
	return Schema{db: db, now: now}
}

func LoadMigrations() ([]storage.SQLMigration, error) {
	scripts, err := storage.LoadSQLMigrations(migrations.SQLite())
	if err == nil && len(scripts) < HistoryVersion {
		return nil, fmt.Errorf("missing required Hub migrations")
	}
	return scripts, err
}

func (s Schema) Audit(ctx context.Context) (storage.MigrationStatus, error) {
	scripts, err := LoadMigrations()
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	return s.auditPlan(ctx, scripts)
}

func (s Schema) auditPlan(ctx context.Context, scripts []storage.SQLMigration) (storage.MigrationStatus, error) {
	return s.transact(ctx, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (storage.MigrationStatus, error) {
		return inspectMigrations(ctx, tx, scripts)
	})
}

func (s Schema) Migrate(ctx context.Context) (storage.MigrationStatus, error) {
	scripts, err := LoadMigrations()
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	return s.ApplyPlan(ctx, scripts)
}

func (s Schema) Identity(ctx context.Context) (storage.Identity, error) {
	version, err := Version(ctx, s.db)
	if err != nil {
		return storage.Identity{}, err
	}
	audit, err := s.Audit(ctx)
	if err != nil {
		return storage.Identity{}, err
	}
	return storage.Identity{Engine: "sqlite", EngineVersion: version, SchemaVersion: audit.Version, TargetVersion: audit.TargetVersion}, nil
}

func (s Schema) transact(ctx context.Context, opts *sql.TxOptions, run func(*sql.Tx) (storage.MigrationStatus, error)) (storage.MigrationStatus, error) {
	var tx *sql.Tx
	var err error
	if opts == nil {
		tx, err = beginStartupWrite(ctx, s.db)
	} else {
		tx, err = s.db.BeginTx(ctx, opts)
	}
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	defer func() { _ = tx.Rollback() }()
	status, err := run(tx)
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	if err := tx.Commit(); err != nil {
		if opts == nil {
			return storage.MigrationStatus{}, &schemaCommitError{err}
		}
		return storage.MigrationStatus{}, err
	}
	return status, nil
}

type schemaCommitError struct{ error }

func (err *schemaCommitError) Unwrap() error { return err.error }

// inspectMigrations verifies the version marker and every recorded checksum.
func inspectMigrations(ctx context.Context, tx *sql.Tx, scripts []storage.SQLMigration) (storage.MigrationStatus, error) {
	status := storage.MigrationStatus{TargetVersion: len(scripts), History: []storage.MigrationRecord{}}
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&status.Version); err != nil {
		return status, err
	}
	if status.Version < 0 || status.Version > status.TargetVersion {
		return status, fmt.Errorf("unsupported Hub schema version %d (this binary supports up to %d)", status.Version, status.TargetVersion)
	}
	if status.Version < HistoryVersion {
		return status, checkSchema(ctx, tx, scripts[:status.Version], true)
	}
	rows, err := tx.QueryContext(ctx, "SELECT version,filename,sha256,origin,recorded_at FROM schema_migrations ORDER BY version")
	if err != nil {
		return status, fmt.Errorf("cannot read Hub SQL history: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var record storage.MigrationRecord
		if err := rows.Scan(&record.Version, &record.Filename, &record.SHA256, &record.Origin, &record.RecordedAt); err != nil {
			return status, err
		}
		next := len(status.History) + 1
		if next > status.Version || record.Version != next {
			return status, fmt.Errorf("Hub SQL history is inconsistent at version %d", next)
		}
		script := scripts[next-1]
		if record.Filename != script.Filename || record.SHA256 != script.SHA256 {
			return status, fmt.Errorf("Hub SQL history checksum or filename mismatch at version %d (%s)", next, script.Filename)
		}
		if record.Origin != "applied" && !(record.Origin == "legacy" && next < HistoryVersion) {
			return status, fmt.Errorf("invalid Hub SQL history origin at version %d", next)
		}
		if _, err := time.Parse(time.RFC3339Nano, record.RecordedAt); err != nil {
			return status, fmt.Errorf("invalid Hub SQL history timestamp at version %d", next)
		}
		status.History = append(status.History, record)
	}
	if err := rows.Err(); err != nil {
		return status, err
	}
	if len(status.History) != status.Version {
		return status, fmt.Errorf("Hub SQL history has %d entries for schema version %d", len(status.History), status.Version)
	}
	return status, checkSchema(ctx, tx, scripts[:status.Version], false)
}

// checkSchema checks the physical catalog against the published migrations.
// Before SQL history was introduced, legacy adoption requires an exact match.
func checkSchema(ctx context.Context, tx *sql.Tx, scripts []storage.SQLMigration, legacy bool) error {
	actual, err := schemaObjects(ctx, tx)
	if err != nil {
		return err
	}
	if len(scripts) == 0 {
		if len(actual) != 0 {
			return fmt.Errorf("non-empty Hub database has no schema version")
		}
		return nil
	}

	reference, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return err
	}
	defer reference.Close()
	reference.SetMaxOpenConns(1)
	for _, script := range scripts {
		if _, err := reference.ExecContext(ctx, script.SQL); err != nil {
			return fmt.Errorf("build schema reference from %s: %w", script.Filename, err)
		}
	}
	expected, err := schemaObjects(ctx, reference)
	if err != nil {
		return err
	}
	if legacy {
		if !slices.Equal(actual, expected) {
			return fmt.Errorf("legacy Hub schema does not match version %d; SQL history was not backfilled", len(scripts))
		}
		return nil
	}
	byName := make(map[[2]string]schemaObject, len(actual))
	for _, object := range actual {
		byName[[2]string{object.kind, object.name}] = object
	}
	for _, object := range expected {
		saved, found := byName[[2]string{object.kind, object.name}]
		if !found {
			return fmt.Errorf("Hub schema version %d is missing %s %q", len(scripts), object.kind, object.name)
		}
		if saved != object {
			return fmt.Errorf("Hub schema version %d has a different definition for %s %q", len(scripts), object.kind, object.name)
		}
	}
	if len(scripts) >= cutoverVersion {
		return checkCutoverFences(ctx, tx, actual)
	}
	return nil
}

type schemaObject struct {
	kind, name, table, definition string
}

// schemaObjects excludes SQLite-generated indexes and internal tables.
type catalogQuery interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func schemaObjects(ctx context.Context, db catalogQuery) ([]schemaObject, error) {
	rows, err := db.QueryContext(ctx, `SELECT type,name,tbl_name,COALESCE(sql,'')
		FROM sqlite_schema WHERE substr(name,1,7) <> 'sqlite_' ORDER BY type,name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var objects []schemaObject
	for rows.Next() {
		var object schemaObject
		if err := rows.Scan(&object.kind, &object.name, &object.table, &object.definition); err != nil {
			return nil, err
		}
		objects = append(objects, object)
	}
	return objects, rows.Err()
}

// ApplyPlan commits schema, version and receipts together, or rolls them all back.
func (s Schema) ApplyPlan(ctx context.Context, scripts []storage.SQLMigration) (storage.MigrationStatus, error) {
	var version int
	if err := s.db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return storage.MigrationStatus{}, err
	}
	if version >= len(scripts) {
		return s.auditPlan(ctx, scripts)
	}
	// An instance that waited for an upgrader releases the writer as soon as it
	// sees the target marker. The complete ledger and catalog audit then runs
	// on a consistent read snapshot, concurrently with the other instances.
	var alreadyCurrent bool
	result, err := s.transact(ctx, nil, func(tx *sql.Tx) (storage.MigrationStatus, error) {
		var lockedVersion int
		if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&lockedVersion); err != nil {
			return storage.MigrationStatus{}, err
		}
		if lockedVersion >= len(scripts) {
			alreadyCurrent = true
			return storage.MigrationStatus{}, nil
		}
		status, err := inspectMigrations(ctx, tx, scripts)
		if err != nil || status.Version == status.TargetVersion {
			return status, err
		}
		if status.Version >= cutoverVersion {
			if err := RequireCutoverWritable(ctx, tx); err != nil {
				return status, err
			}
		}
		record := func(index int, origin string) {
			script := scripts[index]
			status.Recorded = append(status.Recorded, storage.MigrationRecord{
				Version: index + 1, Filename: script.Filename, SHA256: script.SHA256, Origin: origin,
				RecordedAt: s.now().UTC().Format(time.RFC3339Nano),
			})
		}
		if status.Version < HistoryVersion {
			for i := 0; i < status.Version; i++ {
				record(i, "legacy")
			}
		}
		for i := status.Version; i < status.TargetVersion; i++ {
			if _, err := tx.ExecContext(ctx, scripts[i].SQL); err != nil {
				return status, fmt.Errorf("apply Hub migration %s: %w", scripts[i].Filename, err)
			}
			record(i, "applied")
		}
		for _, row := range status.Recorded {
			if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations(version,filename,sha256,origin,recorded_at)
				VALUES(?,?,?,?,?)`, row.Version, row.Filename, row.SHA256, row.Origin, row.RecordedAt); err != nil {
				return status, fmt.Errorf("record Hub migration %s: %w", row.Filename, err)
			}
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", status.TargetVersion)); err != nil {
			return status, err
		}
		if err := checkSchema(ctx, tx, scripts, false); err != nil {
			return status, err
		}
		status.Version = status.TargetVersion
		status.History = append(status.History, status.Recorded...)
		return status, nil
	})
	if err == nil && alreadyCurrent {
		return s.auditPlan(ctx, scripts)
	}
	return result, err
}
