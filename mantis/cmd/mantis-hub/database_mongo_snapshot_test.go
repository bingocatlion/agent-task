// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMongoBackupCLIRequiresKeyringForNativeDatabase(t *testing.T) {
	t.Setenv("MANTIS_MONGODB_BACKUP_KEY_FILE", "")
	out := filepath.Join(t.TempDir(), "backup")

	err := run(t.Context(), []string{"db-backup", "-driver", "mongodb", "-out", out})

	if err == nil || !strings.Contains(err.Error(), "MANTIS_MONGODB_BACKUP_KEY_FILE") {
		t.Fatalf("MongoDB backup did not validate its independent keyring: %v", err)
	}
}

func TestMongoBackupCLISelectsConfiguredMongoDatabase(t *testing.T) {
	t.Setenv("MANTIS_MONGODB_URI", "")
	t.Setenv("MANTIS_GRAPH_BLOB_DIR", "")
	t.Setenv("MANTIS_CONTENT_KEY_FILE", "")
	directory := t.TempDir()
	keyFile := filepath.Join(directory, "keys")
	if err := os.WriteFile(keyFile, []byte(`{"active":"fixture","keys":{"fixture":"YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE="}}`), 0600); err != nil {
		t.Fatal(err)
	}
	base := []string{"db-backup", "-driver", "mongodb", "-out", filepath.Join(directory, "backup"), "-backup-key-file", keyFile}
	for _, tc := range []struct {
		name, expected string
		flags          []string
	}{
		{name: "configured server", expected: "MANTIS_MONGODB_URI"},
		{name: "SQLite path", expected: "MongoDB uses MANTIS_MONGODB_URI", flags: []string{"-db", "local.sqlite"}},
		{name: "tenant option", expected: "cover the configured database", flags: []string{"-tenant", "team"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append(append([]string(nil), base...), tc.flags...)
			err := run(t.Context(), args)
			if err == nil || !strings.Contains(err.Error(), tc.expected) {
				t.Fatalf("backup used an unexpected configuration: %v", err)
			}
		})
	}
}
