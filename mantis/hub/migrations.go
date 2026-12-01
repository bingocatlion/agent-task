package hub

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"slices"
	"strings"
	"time"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

// historyVersion introduced the durable SQL audit records. Earlier releases
// used PRAGMA user_version alone.
const historyVersion = 3

// MigrationRecord identifies the exact SQL and when its outcome was recorded.
type MigrationRecord struct {
	Version    int    `json:"version"`
	Filename   string `json:"filename"`
	SHA256     string `json:"sha256"`
	Origin     string `json:"origin"`
	RecordedAt string `json:"recorded_at"`
}

// MigrationStatus describes the database version and its verified SQL history.
type MigrationStatus struct {
	Version       int               `json:"version"`
	TargetVersion int               `json:"target_version"`
	History       []MigrationRecord `json:"history"`
	Recorded      []MigrationRecord `json:"-"`
}

type migrationScript struct {
	name string
	sql  string
	sum  string
}

// loadMigrations requires an append-only, gap-free list of versioned SQL files.
func loadMigrations() ([]migrationScript, error) {
	files, err := migrationFiles.ReadDir("migrations")
	if err != nil {
		return nil, err
	}
	if len(files) < historyVersion {
		return nil, fmt.Errorf("missing required Hub migrations")
	}
	scripts := make([]migrationScript, 0, len(files))
	for i, file := range files {
		name := file.Name()
		if file.IsDir() || !strings.HasPrefix(name, fmt.Sprintf("%03d_", i+1)) || !strings.HasSuffix(name, ".sql") {
			return nil, fmt.Errorf("invalid Hub migration sequence at %q", name)
		}
		content, err := migrationFiles.ReadFile("migrations/" + name)
		if err != nil {
			return nil, err
		}
		body := string(content)
		scripts = append(scripts, migrationScript{name, body, hash(body)})
	}
	return scripts, nil
}

// inspectMigrations verifies the version marker and every recorded checksum.
func inspectMigrations(ctx context.Context, tx *sql.Tx, scripts []migrationScript) (MigrationStatus, error) {
	status := MigrationStatus{TargetVersion: len(scripts), History: []MigrationRecord{}}
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&status.Version); err != nil {
		return status, err
	}
	if status.Version < 0 || status.Version > status.TargetVersion {
		return status, fmt.Errorf("unsupported Hub schema version %d (this binary supports up to %d)", status.Version, status.TargetVersion)
	}
	if status.Version < historyVersion {
		return status, checkLegacySchema(ctx, tx, scripts[:status.Version])
	}
	rows, err := tx.QueryContext(ctx, "SELECT version,filename,sha256,origin,recorded_at FROM schema_migrations ORDER BY version")
	if err != nil {
		return status, fmt.Errorf("cannot read Hub SQL history: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var record MigrationRecord
		if err := rows.Scan(&record.Version, &record.Filename, &record.SHA256, &record.Origin, &record.RecordedAt); err != nil {
			return status, err
		}
		next := len(status.History) + 1
		if next > status.Version || record.Version != next {
			return status, fmt.Errorf("Hub SQL history is inconsistent at version %d", next)
		}
		script := scripts[next-1]
		if record.Filename != script.name || record.SHA256 != script.sum {
			return status, fmt.Errorf("Hub SQL history checksum or filename mismatch at version %d (%s)", next, script.name)
		}
		if record.Origin != "applied" && !(record.Origin == "legacy" && next < historyVersion) {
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
	return status, nil
}

// checkLegacySchema identifies old releases by comparing their schema objects
// with the embedded SQL. An empty database is the only valid version-zero state.
func checkLegacySchema(ctx context.Context, tx *sql.Tx, scripts []migrationScript) error {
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
		if _, err := reference.ExecContext(ctx, script.sql); err != nil {
			return fmt.Errorf("build schema reference from %s: %w", script.name, err)
		}
	}
	expected, err := schemaObjects(ctx, reference)
	if err != nil {
		return err
	}
	if !slices.Equal(actual, expected) {
		return fmt.Errorf("legacy Hub schema does not match version %d; SQL history was not backfilled", len(scripts))
	}
	return nil
}

type schemaObject struct {
	kind, name, table, definition string
}

// schemaObjects excludes SQLite-generated indexes and internal tables.
func schemaObjects(ctx context.Context, db queryer) ([]schemaObject, error) {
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

// Init preserves the existing initialization API for embedded callers.
func (s *Store) Init(ctx context.Context) error {
	_, err := s.Migrate(ctx)
	return err
}

// Ready checks that the stored metadata is valid and no migrations are pending.
func (s *Store) Ready(ctx context.Context) error {
	status, err := s.MigrationStatus(ctx)
	if err != nil {
		return err
	}
	if status.Version != status.TargetVersion {
		return fmt.Errorf("Hub schema version %d requires upgrade to %d", status.Version, status.TargetVersion)
	}
	return nil
}

// MigrationStatus inspects the schema and SQL history without applying SQL.
func (s *Store) MigrationStatus(ctx context.Context) (MigrationStatus, error) {
	scripts, err := loadMigrations()
	if err != nil {
		return MigrationStatus{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (MigrationStatus, error) {
		return inspectMigrations(ctx, tx, scripts)
	})
}

// Migrate audits and upgrades the schema under the same SQLite write transaction.
func (s *Store) Migrate(ctx context.Context) (MigrationStatus, error) {
	scripts, err := loadMigrations()
	if err != nil {
		return MigrationStatus{}, err
	}
	return s.applyMigrations(ctx, scripts)
}

// applyMigrations commits schema, version and receipts together, or rolls them all back.
func (s *Store) applyMigrations(ctx context.Context, scripts []migrationScript) (MigrationStatus, error) {
	return inTx(ctx, s.db, func(tx *sql.Tx) (MigrationStatus, error) {
		status, err := inspectMigrations(ctx, tx, scripts)
		if err != nil || status.Version == status.TargetVersion {
			return status, err
		}
		record := func(index int, origin string) {
			script := scripts[index]
			status.Recorded = append(status.Recorded, MigrationRecord{
				Version: index + 1, Filename: script.name, SHA256: script.sum, Origin: origin,
				RecordedAt: s.now().UTC().Format(time.RFC3339Nano),
			})
		}
		if status.Version < historyVersion {
			for i := 0; i < status.Version; i++ {
				record(i, "legacy")
			}
		}
		for i := status.Version; i < status.TargetVersion; i++ {
			if _, err := tx.ExecContext(ctx, scripts[i].sql); err != nil {
				return status, fmt.Errorf("apply Hub migration %s: %w", scripts[i].name, err)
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
		status.Version = status.TargetVersion
		status.History = append(status.History, status.Recorded...)
		return status, nil
	})
}
