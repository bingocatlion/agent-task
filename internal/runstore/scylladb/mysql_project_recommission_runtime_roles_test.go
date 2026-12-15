// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import "testing"

func TestRecommissionRuntimeExcludesDecisionAndUnplannedRoles(t *testing.T) {
	target := mySQLScyllaTarget{
		candidate: MySQLScyllaCandidate{Administrator: ConnectionConfig{Username: "admin"}, Stager: "stager", Reader: "reader"},
		handoff:   &mySQLScyllaHandoffRoles{runtime: "retired", retiredRuntime: true, returnAuditor: "audit", returnRestorer: "restore"},
	}
	role := func(name string, super, login bool) map[string]any {
		return map[string]any{"role": name, "super": super, "login": login}
	}
	base := []map[string]any{
		role("admin", true, false), role("reader", false, false), role("stager", false, false),
		role("audit", false, true), role("retired", false, false), role("restore", false, false),
	}
	full := append(base, role("next", false, true))
	full = full[:len(full):len(full)] // Keep appended negative cases independent.
	if !target.validRecommissionInventory(full, "next") {
		t.Fatal("rejected sealed inventory with the planned Worker")
	}
	for _, rows := range [][]map[string]any{
		append(full, role("decision", false, true)), append(full, role("decision", false, false)),
		append(full, role("other", false, false)), append(base, role("decision", false, true)),
		append(base, role("next", true, true)), append(base, role("next", false, false)),
	} {
		if target.validRecommissionInventory(rows, "next") {
			t.Fatalf("accepted unexpected runtime inventory %+v", rows)
		}
	}
}

func TestRecommissionRuntimeRequiresBoundedHandoffGrants(t *testing.T) {
	target := mySQLScyllaTarget{candidate: MySQLScyllaCandidate{Administrator: ConnectionConfig{Keyspace: "candidate"}}}
	grant := func(grantee, resource, permission string) map[string]any {
		return map[string]any{"role": grantee, "resource": resource, "permission": permission}
	}
	write := func(table string) map[string]any {
		return grant("next", "<table candidate."+table+">", "MODIFY")
	}
	// Pin the permitted relations independently of the production allowlist.
	exact := []map[string]any{
		grant("next", "<keyspace candidate>", "SELECT"),
		write(engineInstanceTable), write(runCommandTable), write(runIndexTable), write(projectTable),
		write(runnerRegistryTable), write(fixedAdmissionQueueTable), write(taskAuthorityTable), write(taskQueueTable),
		write(taskByRunTable), write(taskCatalogTable), write(taskActiveTable),
	}
	valid := func(rows []map[string]any) bool { return target.validRecommissionRuntimeGrants(rows, "next") }
	if !valid(exact) {
		t.Fatal("rejected the exact handoff Worker grant set")
	}
	for i := range exact {
		remaining := append([]map[string]any{}, exact[:i]...)
		if valid(append(remaining, exact[i+1:]...)) {
			t.Fatalf("accepted missing grant %+v", exact[i])
		}
	}
	for _, extra := range []map[string]any{
		exact[0], exact[1], grant("next", "<keyspace candidate>", "MODIFY"),
		grant("next", "<keyspace candidate>", "AUTHORIZE"), write(catalogHistoryTable),
		write(mySQLHandoffTable), write(mySQLStageClaimTable), write(mySQLRunPublicationTable),
		write(scyllaProjectRestoreTable), write(scyllaProjectRecommissionTable), write(runIndexBucketsTable),
	} {
		if valid(append(exact, extra)) {
			t.Fatalf("accepted additional runtime grant %+v", extra)
		}
	}
	for _, replacement := range []map[string]any{
		grant("decision", "<keyspace candidate>", "SELECT"), grant("next", "<keyspace other>", "SELECT"),
		grant("next", "<keyspace candidate>", "MODIFY"), grant("next", "<all keyspaces>", "SELECT"),
	} {
		if valid(append([]map[string]any{replacement}, exact[1:]...)) {
			t.Fatalf("accepted substituted runtime grant %+v", replacement)
		}
	}
}
