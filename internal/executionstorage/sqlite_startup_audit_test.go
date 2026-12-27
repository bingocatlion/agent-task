// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestExecutionSQLiteStartupRejectsUnprovisionedStorage(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "execution #1.sqlite")
	audit, err := AuditSQLite(ctx, path)
	if err != nil || audit.Version != 0 || audit.TargetVersion == 0 || len(audit.Pending) != audit.TargetVersion {
		t.Fatalf("unexpected initial audit: %+v, %v", audit, err)
	}
	if db, err := OpenSQLite(ctx, path); db != nil || err == nil || !strings.Contains(err.Error(), "-db-action upgrade") {
		if db != nil {
			db.Close()
		}
		t.Fatalf("unprovisioned storage was admitted: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("startup audit created a database: %v", err)
	}
	if _, err := MigrateSQLite(ctx, path); err != nil {
		t.Fatal(err)
	}
	db, err := OpenSQLite(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var mode string
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("journal mode = %q, error = %v", mode, err)
	}
	cancelled, stop := context.WithCancel(ctx)
	stop()
	if _, err := AuditSQLite(cancelled, path); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled audit returned %v", err)
	}
}

func TestExecutionSQLiteStartupAndUpgradeRefuseAlteredAuditLedger(t *testing.T) {
	for _, tc := range []struct {
		name, change, diagnostic string
	}{
		{"newer schema", "PRAGMA user_version = 1000", "exceeds supported range"},
		{"missing migration", "DELETE FROM mantis_execution_schema_history WHERE version = 1", "audit failed at version 1"},
		{"invalid migration time", "UPDATE mantis_execution_schema_history SET applied_at = 'not-a-timestamp' WHERE version = 1", "audit failed"},
		{"pending catalog objects", "CREATE TABLE outside_migration_history (id INTEGER PRIMARY KEY)", "unrecorded objects"},
		{"altered ledger table", "ALTER TABLE mantis_execution_schema_history ADD COLUMN extra TEXT", "missing or modified"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "execution.sqlite")
			if _, err := MigrateSQLite(ctx, path); err != nil {
				t.Fatal(err)
			}
			db, err := open(path, "rw")
			if err != nil {
				t.Fatal(err)
			}
			_, changeErr := db.ExecContext(ctx, tc.change)
			if err := errors.Join(changeErr, db.Close()); err != nil {
				t.Fatal(err)
			}
			readState := func() (int, string, map[string]string) {
				t.Helper()
				db, err := open(path, "ro")
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				var version int
				if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
					t.Fatal(err)
				}
				var contents string
				if err := db.QueryRowContext(ctx, "SELECT group_concat(version || ':' || applied_at, '|') FROM mantis_execution_schema_history").Scan(&contents); err != nil {
					t.Fatal(err)
				}
				schema, err := catalog(ctx, db)
				if err != nil {
					t.Fatal(err)
				}
				return version, contents, schema
			}
			version, history, schema := readState()
			if db, err := OpenSQLite(ctx, path); db != nil || err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
				if db != nil {
					db.Close()
				}
				t.Fatalf("startup accepted the changed release database or returned an unexpected error: %v", err)
			}
			if _, err := MigrateSQLite(ctx, path); err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("upgrade accepted the changed release database or returned an unexpected error: %v", err)
			}
			if gotVersion, gotHistory, gotSchema := readState(); gotVersion != version || gotHistory != history || !maps.Equal(gotSchema, schema) {
				t.Fatal("refused startup or upgrade changed the release version, ledger or schema")
			}
		})
	}
}
