// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"slices"
	"testing"

	"github.com/gocql/gocql"
)

func cutoverRoleFixture() *mySQLScyllaTarget {
	return &mySQLScyllaTarget{
		candidate:    MySQLScyllaCandidate{Administrator: ConnectionConfig{Keyspace: "candidate", Username: "admin"}, Stager: "stager", Reader: "reader"},
		handoff:      &mySQLScyllaHandoffRoles{runtime: "retired", retiredRuntime: true, returnAuditor: "audit", returnRestorer: "restore"},
		recommission: &scyllaWorkerRecommission{decisionRole: "old_decision", nextWorkerRole: "commissioned"},
	}
}

func TestScyllaCutoverMaintenanceInventoryAndClients(t *testing.T) {
	target := cutoverRoleFixture()
	role := func(name string, super, login bool) map[string]any {
		return map[string]any{"role": name, "super": super, "login": login}
	}
	for _, phase := range []scyllaCutoverRolePhase{scyllaCutoverInstall, scyllaCutoverDecide, scyllaCutoverVerify} {
		required := []map[string]any{
			role("admin", true, phase == scyllaCutoverInstall), role("audit", false, true),
			role("stager", false, false), role("reader", false, false),
		}
		retired := []string{"commissioned", "retired", "restore"}
		absent := []string{"old_decision", "ordinary_api", "ordinary_worker"}
		switch phase {
		case scyllaCutoverInstall:
			absent = append(absent, "decision")
		case scyllaCutoverDecide:
			required = append(required, role("decision", false, true))
		case scyllaCutoverVerify:
			retired = append(retired, "decision")
		}
		valid := func(rows []map[string]any) bool {
			return target.validCutoverMaintenanceInventory(rows, phase, "decision")
		}
		if !valid(required) {
			t.Fatalf("phase %d refused retired roles that were dropped", phase)
		}
		for i, row := range required {
			other := slices.Delete(slices.Clone(required), i, i+1)
			name := row["role"].(string)
			super, login := row["super"].(bool), row["login"].(bool)
			if valid(other) || valid(append(other, role(name, !super, login))) || valid(append(other, role(name, super, !login))) ||
				valid(append(required, row)) || target.cutoverMaintenanceClient(phase, "decision", name) != login {
				t.Fatalf("phase %d accepted inventory or client drift for %s", phase, name)
			}
		}
		for _, name := range retired {
			if valid(append(required, role(name, false, true))) || valid(append(required, role(name, true, false))) {
				t.Fatalf("phase %d accepted a live or privileged retired role %s", phase, name)
			}
			required = append(required, role(name, false, false))
		}
		if !valid(required) {
			t.Fatalf("phase %d refused locked retired roles", phase)
		}
		for _, name := range absent {
			if valid(append(required, role(name, false, false))) || valid(append(required, role(name, false, true))) {
				t.Fatalf("phase %d accepted unexpected role %s", phase, name)
			}
		}
		for _, name := range slices.Concat(retired, absent, []string{""}) {
			if target.cutoverMaintenanceClient(phase, "decision", name) {
				t.Fatalf("phase %d accepted a stale or unknown client %q", phase, name)
			}
		}
	}
}

func TestScyllaCutoverMaintenanceRejectsWrongSessionsBeforeQueries(t *testing.T) {
	target := cutoverRoleFixture()
	target.admin = &gocql.Session{}
	writer := &gocql.Session{}
	for _, attempt := range []struct {
		phase  scyllaCutoverRolePhase
		writer *gocql.Session
	}{
		{0, nil}, {scyllaCutoverInstall, writer}, {scyllaCutoverDecide, nil},
		{scyllaCutoverDecide, target.admin}, {scyllaCutoverVerify, writer},
	} {
		if target.checkCutoverMaintenanceRoles(t.Context(), attempt.phase, "decision", attempt.writer) == nil {
			t.Fatalf("accepted incompatible sessions for phase %d", attempt.phase)
		}
	}
	for _, name := range []string{"", "admin", "stager", "reader", "audit", "restore", "retired", "old_decision", "commissioned", `bad"role`} {
		if target.checkCutoverMaintenanceRoles(t.Context(), scyllaCutoverDecide, name, writer) == nil ||
			target.checkCutoverMaintenanceRoles(t.Context(), scyllaCutoverVerify, name, nil) == nil {
			t.Fatalf("accepted invalid decision role %q", name)
		}
	}
}

func TestScyllaCutoverDecisionGrantsOnlyReachV29Journal(t *testing.T) {
	target := cutoverRoleFixture()
	const journal = "<table candidate.mantis_execution_mysql_runtime_cutover>"
	grant := func(role, resource, permission string) map[string]any {
		return map[string]any{"role": role, "resource": resource, "permission": permission}
	}
	read, write := grant("decision", journal, "SELECT"), grant("decision", journal, "MODIFY")
	if !target.validCutoverDecisionGrants([]map[string]any{write, read}, "decision") {
		t.Fatal("refused exact journal permissions")
	}
	for _, rows := range [][]map[string]any{
		{read}, {write}, {read, write, read}, {read, write, write},
		{read, grant("old_decision", journal, "MODIFY")},
		{read, grant("decision", "<table candidate."+scyllaProjectRecommissionTable+">", "MODIFY")},
		{read, grant("decision", "<table other."+scyllaProjectCutoverTable+">", "MODIFY")},
		{read, grant("decision", "<keyspace candidate>", "MODIFY")},
		{grant("decision", "<keyspace candidate>", "SELECT"), write},
		{read, write, grant("decision", journal, "AUTHORIZE")},
	} {
		if target.validCutoverDecisionGrants(rows, "decision") {
			t.Fatalf("accepted unexpected journal grants: %+v", rows)
		}
	}
}

func TestScyllaCutoverNestedInventoryRequiresExactMaintenanceScope(t *testing.T) {
	// The same dispatch is reached by checkHandoffIdentity while re-reading
	// the v27 restore. A v28 auditor-only fallback would reject the DBA or
	// signer and would also lose the v29 session and role-name checks.
	target := cutoverRoleFixture()
	target.admin = &gocql.Session{}
	target.cutoverCatalog = &scyllaProjectCutoverCatalog{}
	if err := target.checkRoleInventory(t.Context()); err == nil || err.Error() != "ScyllaDB runtime cutover requires its exact maintenance scope" {
		t.Fatalf("v29 catalog fell back to a predecessor inventory: %v", err)
	}
	for _, scope := range []scyllaCutoverMaintenance{
		{phase: scyllaCutoverInstall, writer: &gocql.Session{}},
		{phase: scyllaCutoverDecide, decisionRole: "decision"},
		{phase: scyllaCutoverVerify, decisionRole: "commissioned"},
	} {
		target.cutoverMaintenance = &scope
		want := target.checkCutoverMaintenanceRoles(t.Context(), scope.phase, scope.decisionRole, scope.writer)
		if err := target.checkRoleInventory(t.Context()); want == nil || err == nil || err.Error() != want.Error() {
			t.Fatalf("nested check lost maintenance phase %d: got %v, want %v", scope.phase, err, want)
		}
	}
}
