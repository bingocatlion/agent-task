// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"strings"
	"testing"
)

func TestScyllaCutoverPreflightRequiresExactCoordinatesAndOriginalOwner(t *testing.T) {
	t.Setenv("MANTIS_POSTGRES_DSN", "invalid unreachable fixture DSN")
	t.Setenv("MANTIS_OWNER_TOKEN", "")
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"missing action", nil, "requires seal or activate"},
		{"missing generation", []string{"seal", "-tenant", "team", "-operation", "move", "-target-id", "target"}, "a positive -generation"},
		{"missing target", []string{"activate", "-tenant", "team", "-operation", "move", "-generation", "2"}, "valid -tenant, -operation, -target-id"},
		{"missing owner", []string{"activate", "-tenant", "team", "-operation", "move", "-generation", "2", "-target-id", "target"}, "MANTIS_OWNER_TOKEN"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := run(t.Context(), append([]string{"db-scylla-cutover"}, tc.args...))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected cutover preflight %q, got %v", tc.want, err)
			}
		})
	}
}
