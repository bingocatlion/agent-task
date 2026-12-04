// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"strings"
	"testing"
)

func TestDatabaseProbeDoesNotFallbackToSQLite(t *testing.T) {
	t.Setenv("MANTIS_DB_DRIVER", "")
	t.Setenv("MANTIS_MONGODB_DATABASE", "")
	t.Setenv("MANTIS_MONGODB_URI", "")
	if err := run(t.Context(), []string{"db-probe", "-driver", "mongodb"}); err == nil || !strings.Contains(err.Error(), "MANTIS_MONGODB_URI") {
		t.Fatalf("expected MongoDB connection configuration error, got %v", err)
	}
	if err := run(t.Context(), []string{"db-probe", "-driver", "sqlite"}); err == nil || !strings.Contains(err.Error(), "-driver mongodb") {
		t.Fatalf("expected unsupported database probe error, got %v", err)
	}
}

func TestDatabaseProbeSelectsScyllaDBWithoutFallback(t *testing.T) {
	t.Setenv("MANTIS_DB_DRIVER", "scylladb")
	t.Setenv("MANTIS_SCYLLADB_PORT", "")
	t.Setenv("MANTIS_SCYLLADB_DEV_MODE", "")
	t.Setenv("MANTIS_SCYLLADB_HOSTS", "")
	if err := run(t.Context(), []string{"db-probe"}); err == nil || !strings.Contains(err.Error(), "MANTIS_SCYLLADB_HOSTS") {
		t.Fatalf("expected an explicit ScyllaDB configuration error, got %v", err)
	}
}

func TestScyllaDatabaseCommandsSelectNativeSchema(t *testing.T) {
	t.Setenv("MANTIS_SCYLLADB_PORT", "")
	t.Setenv("MANTIS_SCYLLADB_DEV_MODE", "")
	t.Setenv("MANTIS_SCYLLADB_HOSTS", "")
	for _, command := range []string{"init", "db-status"} {
		if err := run(t.Context(), []string{command, "-driver", "scylladb", "-db", "unexpected.sqlite"}); err == nil || !strings.Contains(err.Error(), "-db is a SQLite file flag") {
			t.Fatalf("%s accepted a SQLite path: %v", command, err)
		}
		if err := run(t.Context(), []string{command, "-driver", "scylladb"}); err == nil || !strings.Contains(err.Error(), "MANTIS_SCYLLADB_HOSTS") {
			t.Fatalf("%s did not select the ScyllaDB catalog: %v", command, err)
		}
	}
}

func TestMongoMigrationCommandsRejectSQLitePathBeforeConnecting(t *testing.T) {
	t.Setenv("MANTIS_MONGODB_URI", "")
	for _, subcommand := range []string{"init", "db-status"} {
		if err := run(t.Context(), []string{subcommand, "-driver", "mongodb", "-db", "forbidden.sqlite"}); err == nil || !strings.Contains(err.Error(), "-db is a SQLite file flag") {
			t.Fatalf("%s did not reject the SQLite path: %v", subcommand, err)
		}
		if err := run(t.Context(), []string{subcommand, "-driver", "mongodb"}); err == nil || !strings.Contains(err.Error(), "MANTIS_MONGODB_URI") {
			t.Fatalf("%s did not select the MongoDB setup path: %v", subcommand, err)
		}
	}
}
