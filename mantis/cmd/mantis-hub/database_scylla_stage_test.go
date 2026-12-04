// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"strings"
	"testing"
)

// TestScyllaStageRejectsUnverifiedInputBeforeConnecting verifies offline CLI preflight.
func TestScyllaStageRejectsUnverifiedInputBeforeConnecting(t *testing.T) {
	t.Setenv("MANTIS_POSTGRES_DSN", "invalid unreachable fixture DSN")
	for _, item := range []struct {
		args []string
		want string
	}{
		{[]string{"-tenant", "team", "-backup", t.TempDir()}, "requires a valid -tenant and -operation"},
		{[]string{"-tenant", "team", "-operation", "move", "-backup", t.TempDir(), "-backup-key-file", "fixture-missing-key.json"}, "fixture-missing-key.json"},
	} {
		if err := run(t.Context(), append([]string{"db-scylla-stage"}, item.args...)); err == nil || !strings.Contains(err.Error(), item.want) {
			t.Fatalf("expected stage preflight %q, got %v", item.want, err)
		}
	}
}
