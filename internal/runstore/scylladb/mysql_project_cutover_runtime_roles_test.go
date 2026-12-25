// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"slices"
	"testing"

	"github.com/gocql/gocql"
)

func cutoverRuntimeRoleDecision() MySQLScyllaCutoverDecision {
	api, worker := mysqlScyllaCutoverGrants("candidate")
	return MySQLScyllaCutoverDecision{
		DecisionRole: "decision", RuntimeWriterAuthorized: true,
		Plan: MySQLScyllaCutoverPlan{Keyspace: "candidate", APIRole: "ordinary_api", WorkerRole: "ordinary_worker",
			APIGrants: api, WorkerGrants: worker},
	}
}

func TestScyllaCutoverRuntimeInventoryAndClients(t *testing.T) {
	target, decision := cutoverRoleFixture(), cutoverRuntimeRoleDecision()
	role := func(name string, super, login bool) map[string]any {
		return map[string]any{"role": name, "super": super, "login": login}
	}
	required := []map[string]any{
		role("admin", true, false), role("stager", false, false), role("reader", false, false),
		role("audit", false, true), role("ordinary_api", false, true), role("ordinary_worker", false, true),
	}
	valid := func(rows []map[string]any) bool { return target.validCutoverRuntimeInventory(rows, decision) }
	if !valid(required) {
		t.Fatal("rejected sealed inventory with both ordinary logins")
	}
	for i, row := range required {
		name := row["role"].(string)
		super, login := row["super"].(bool), row["login"].(bool)
		other := slices.Delete(slices.Clone(required), i, i+1)
		if valid(other) || valid(append(required, row)) || valid(append(other, role(name, !super, login))) ||
			valid(append(other, role(name, super, !login))) || target.cutoverRuntimeClient(decision.Plan, name) != login {
			t.Fatalf("incorrect runtime inventory or client admission for %s", name)
		}
	}
	for _, name := range []string{"retired", "restore", "commissioned", "decision"} {
		if valid(append(required, role(name, false, true))) || valid(append(required, role(name, true, false))) ||
			target.cutoverRuntimeClient(decision.Plan, name) {
			t.Fatalf("accepted active or privileged retired role %s", name)
		}
		required = append(required, role(name, false, false))
	}
	if !valid(required) {
		t.Fatal("rejected retired NOLOGIN roles")
	}
	for _, name := range []string{"old_decision", "foreign", ""} {
		if valid(append(required, role(name, false, false))) || valid(append(required, role(name, false, true))) ||
			target.cutoverRuntimeClient(decision.Plan, name) {
			t.Fatalf("accepted unexpected role or client %q", name)
		}
	}
}

func TestScyllaCutoverRuntimeExactServiceGrants(t *testing.T) {
	plan := cutoverRuntimeRoleDecision().Plan
	grant := func(name, resource, permission string) map[string]any {
		return map[string]any{"role": name, "resource": resource, "permission": permission}
	}
	for role, expected := range map[string]MySQLScyllaCutoverRoleGrants{plan.APIRole: plan.APIGrants, plan.WorkerRole: plan.WorkerGrants} {
		peer, peerOnly := plan.WorkerRole, taskByRunTable
		if role == plan.WorkerRole {
			peer, peerOnly = plan.APIRole, accountsTable
		}
		rows := []map[string]any{grant(role, "<keyspace candidate>", "SELECT")}
		for _, table := range expected.ModifyTables {
			rows = append(rows, grant(role, "<table candidate."+table+">", "MODIFY"))
		}
		slices.Reverse(rows)
		valid := func(got []map[string]any) bool { return validCutoverRuntimeGrants(got, role, expected) }
		if !valid(rows) {
			t.Fatalf("rejected exact grants for %s", role)
		}
		for i, row := range rows {
			other := slices.Delete(slices.Clone(rows), i, i+1)
			resource := row["resource"].(string)
			if valid(other) || valid(append(rows, row)) || valid(append(other, grant(peer, resource, row["permission"].(string)))) ||
				valid(append(other, grant(role, resource, "AUTHORIZE"))) {
				t.Fatalf("accepted incorrect %s grant for %s", role, resource)
			}
		}
		for _, resource := range []string{"<keyspace candidate>", "<table candidate." + scyllaProjectCutoverTable + ">",
			"<table candidate." + scyllaProjectRecommissionTable + ">", "<table candidate." + peerOnly + ">",
			"<table other." + projectTable + ">", "<all keyspaces>"} {
			if valid(append(rows, grant(role, resource, "MODIFY"))) {
				t.Fatalf("accepted unplanned %s write to %s", role, resource)
			}
		}
	}
}

func TestScyllaCutoverRuntimeRejectsDriftBeforeQueries(t *testing.T) {
	target := cutoverRoleFixture()
	target.admin = &gocql.Session{}
	runtime := &gocql.Session{}
	decision := cutoverRuntimeRoleDecision()
	for _, attempt := range []struct {
		session          *gocql.Session
		auditor, service string
	}{
		{nil, "audit", "api"}, {target.admin, "audit", "worker"}, {runtime, "other", "api"}, {runtime, "audit", "unknown"},
	} {
		if target.checkCutoverRuntimeRoles(t.Context(), attempt.session, decision, attempt.auditor, attempt.service, scyllaProjectCutoverCatalogVersion) == nil {
			t.Fatal("accepted unbound sessions or service")
		}
	}
	for _, mutate := range []func(*MySQLScyllaCutoverDecision){
		func(d *MySQLScyllaCutoverDecision) { d.RuntimeWriterAuthorized = false },
		func(d *MySQLScyllaCutoverDecision) { d.Plan.RuntimeWriterAuthorized = true },
		func(d *MySQLScyllaCutoverDecision) { d.Plan.APIRole = "commissioned" },
		func(d *MySQLScyllaCutoverDecision) { d.Plan.WorkerRole = d.Plan.APIRole },
		func(d *MySQLScyllaCutoverDecision) { d.DecisionRole = d.Plan.WorkerRole },
		func(d *MySQLScyllaCutoverDecision) { d.Plan.Keyspace = "other" },
		func(d *MySQLScyllaCutoverDecision) { d.Plan.WorkerGrants.SelectKeyspace = "other" },
		func(d *MySQLScyllaCutoverDecision) { d.Plan.APIGrants.ModifyTables[0] = scyllaProjectCutoverTable },
		func(d *MySQLScyllaCutoverDecision) { d.Plan.WorkerGrants = d.Plan.APIGrants },
	} {
		d := cutoverRuntimeRoleDecision()
		mutate(&d)
		if target.checkCutoverRuntimeRoles(t.Context(), runtime, d, "audit", "api", scyllaProjectCutoverCatalogVersion) == nil {
			t.Fatal("accepted tampered role plan")
		}
	}
}
