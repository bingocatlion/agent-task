// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import "testing"

func TestRecommissionDecisionInventoryPreservesSealedRoles(t *testing.T) {
	target := mySQLScyllaTarget{
		candidate: MySQLScyllaCandidate{Administrator: ConnectionConfig{Username: "admin"}, Stager: "stager", Reader: "reader"},
		handoff:   &mySQLScyllaHandoffRoles{runtime: "retired", retiredRuntime: true, returnAuditor: "audit", returnRestorer: "restore"},
	}
	if err := target.checkRecommissionDecisionRoleName("decide", "next"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"admin", "stager", "reader", "retired", "audit", "restore", "next", "", `bad"role`} {
		if target.checkRecommissionDecisionRoleName(name, "next") == nil {
			t.Fatalf("accepted unsafe decision role %q", name)
		}
	}
	role := func(name string, super, login bool) map[string]any {
		return map[string]any{"role": name, "super": super, "login": login}
	}
	required := []map[string]any{
		role("admin", true, false), role("stager", false, false), role("reader", false, false),
		role("audit", false, true), role("decide", false, true),
	}
	valid := func(rows []map[string]any) bool { return target.validRecommissionInventory(rows, "decide") }
	if !valid(required) || !valid(append(required, role("retired", false, false), role("restore", false, false))) {
		t.Fatal("rejected locked or dropped retired Worker and restorer")
	}
	for _, row := range []map[string]any{
		role("retired", false, true), role("restore", false, true), role("next", false, false),
		role("other", false, true), role("audit", false, true),
	} {
		if valid(append(required, row)) {
			t.Fatalf("accepted unexpected role %+v", row)
		}
	}
	for i, row := range required {
		name := row["role"].(string)
		remaining := append([]map[string]any{}, required[:i]...)
		remaining = append(remaining, required[i+1:]...)
		if valid(remaining) || valid(append(remaining, role(name, !row["super"].(bool), row["login"].(bool)))) ||
			valid(append(remaining, role(name, row["super"].(bool), !row["login"].(bool)))) {
			t.Fatalf("accepted missing or changed role %q", name)
		}
	}
}

func TestRecommissionDecisionGrantsCannotReachRestoredData(t *testing.T) {
	target := mySQLScyllaTarget{candidate: MySQLScyllaCandidate{Administrator: ConnectionConfig{Keyspace: "candidate"}}}
	const relation = "<table candidate.mantis_execution_mysql_worker_recommission>"
	grant := func(role, resource, permission string) map[string]any {
		return map[string]any{"role": role, "resource": resource, "permission": permission}
	}
	read := grant("decide", relation, "SELECT")
	write := grant("decide", relation, "MODIFY")
	if !target.validRecommissionGrants([]map[string]any{read, write}, "decide") {
		t.Fatal("rejected exact decision grants")
	}
	for _, rows := range [][]map[string]any{
		{read}, {write}, {read, read}, {read, write, write},
		{read, grant("decide", "<keyspace candidate>", "MODIFY")},
		{read, grant("inherited", relation, "MODIFY")},
		{read, write, grant("decide", relation, "AUTHORIZE")},
		{read, write, grant("decide", "<table candidate."+projectTable+">", "MODIFY")},
	} {
		if target.validRecommissionGrants(rows, "decide") {
			t.Fatalf("accepted unsafe decision grants %+v", rows)
		}
	}
}
