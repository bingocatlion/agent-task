// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestScyllaDatabaseCommandsRequireExplicitBackupKeyBeforeConnecting(t *testing.T) {
	// given
	t.Setenv("MANTIS_SCYLLADB_BACKUP_KEY_FILE", "")
	t.Setenv("MANTIS_SCYLLADB_PORT", "invalid")
	bundle := filepath.Join(t.TempDir(), "bundle")

	// when
	for _, args := range [][]string{
		{"db-backup", "-driver", "scylladb", "-tenant", "team-a", "-operation", "backup-a", "-out", bundle},
		{"db-restore", "-driver", "scylladb", "-tenant", "team-a", "-backup", bundle},
	} {
		err := run(t.Context(), args)

		// then
		if err == nil || !strings.Contains(err.Error(), "MANTIS_SCYLLADB_BACKUP_KEY_FILE") {
			t.Fatalf("%s bypassed the dedicated backup key requirement: %v", args[0], err)
		}
	}
}

func TestScyllaFreezeCommandRequiresExactGenerationAndRoutesNativeConfig(t *testing.T) {
	t.Setenv("MANTIS_SCYLLADB_PORT", "invalid")
	for _, args := range [][]string{
		{"db-scylla-freeze", "-tenant", "team-a", "-operation", "backup-a"},
		{"db-scylla-freeze", "-tenant", "team-a", "-generation", "8"},
	} {
		err := run(t.Context(), args)
		if err == nil || !strings.Contains(err.Error(), "positive -generation") {
			t.Fatalf("unscoped thaw reached the store: %v", err)
		}
	}
	err := run(t.Context(), []string{"db-scylla-freeze", "-tenant", "team-a"})
	if err == nil || !strings.Contains(err.Error(), "MANTIS_SCYLLADB_PORT") {
		t.Fatalf("freeze command did not reach native configuration: %v", err)
	}
}
