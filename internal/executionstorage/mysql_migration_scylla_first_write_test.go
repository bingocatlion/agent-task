// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"maps"
	"slices"
	"testing"
)

func TestScyllaMySQLFirstWriteGrantReleaseBindsDecisionAndRoles(t *testing.T) {
	ordinary, baseline := testScyllaMySQLOrdinaryReturnBaseline(t)
	decision, err := makeScyllaMySQLOrdinaryReturnDecision(ordinary, baseline)
	if err != nil {
		t.Fatal(err)
	}
	tables := firstWriteTestCatalog()
	i := ScyllaMySQLFirstWriteGrantIntent{Ordinary: ordinary, CatalogTables: tables, VerifiedDecisionSHA256: testScyllaReceiptHash(t, decision)}
	plan, err := PlanScyllaMySQLFirstWriteGrants(i, decision)
	if err != nil {
		t.Fatal(err)
	}
	manifest := plan.Manifest
	binding := baseline.Binding
	if manifest.Database != binding.CandidateDatabase || manifest.ProjectID != binding.Source.ProjectID ||
		manifest.CandidateIdentitySHA256 != binding.CandidateIdentitySHA256 || manifest.API.Account != decision.ProspectiveAPI ||
		manifest.Worker.Account != baseline.ProspectiveRuntime || manifest.API.TLS != "required" || manifest.Worker.TLS != "required" {
		t.Fatalf("unexpected manifest identity: %+v", manifest)
	}
	release, err := makeScyllaMySQLFirstWriteGrantRelease(scyllaFirstWriteOperation{intent: i, manifest: manifest}, decision)
	if err != nil || release.State != "grants-verified" || release.RuntimeWriterAuthorized ||
		release.VerifiedDecisionSHA256 != i.VerifiedDecisionSHA256 || release.ManifestSHA256 != plan.ManifestSHA256 {
		t.Fatalf("bad grant release: %+v %v", release, err)
	}
	slices.Reverse(tables)
	reordered, err := PlanScyllaMySQLFirstWriteGrants(i, decision)
	if err != nil || reordered.ManifestSHA256 != plan.ManifestSHA256 {
		t.Fatalf("catalog order affected the grant digest: %v", err)
	}
	other := decision
	other.ProspectiveAPI = "different@%"
	if _, err := PlanScyllaMySQLFirstWriteGrants(i, other); err == nil {
		t.Fatal("accepted a different preparation decision")
	}
	other = decision
	other.RuntimeWriterAuthorized = true
	i.VerifiedDecisionSHA256 = testScyllaReceiptHash(t, other)
	if _, err := PlanScyllaMySQLFirstWriteGrants(i, other); err == nil {
		t.Fatal("accepted a rehashed SQL 063 receipt claiming runtime authority")
	}
	if _, err := NewScyllaMySQLFirstWriteGrantManifest(ordinary, append(tables, scyllaMySQLReverseNativeTable)); err == nil {
		t.Fatal("accepted the maintenance-only native archive as a business catalog table")
	}
	if _, err := NewScyllaMySQLFirstWriteGrantManifest(ordinary, slices.DeleteFunc(slices.Clone(tables), func(table string) bool {
		return table == "runner_task_events"
	})); err == nil {
		t.Fatal("accepted a catalog without the required Runner result event table")
	}

	roleTables := func(role ScyllaMySQLFirstWriteRoleGrants) map[string][]string {
		out := make(map[string][]string, len(role.Tables))
		for _, grant := range role.Tables {
			out[grant.Table] = grant.Privileges
		}
		return out
	}
	api, worker := roleTables(manifest.API), roleTables(manifest.Worker)
	for _, tc := range []struct {
		table, privilege string
		api, worker      bool
	}{
		{"projects", "UPDATE", true, false},
		{"run_dispatch_keys", "INSERT", true, false},
		{"notification_deliveries", "INSERT", true, false},
		{"engine_instances", "UPDATE", false, true},
		{"run_asset_pins", "INSERT", false, true},
		{"runs", "UPDATE", true, true},
		{"run_nodes", "UPDATE", true, true},
		{"runner_task_events", "INSERT", true, true},
		{"users", "UPDATE", false, false},
		{scyllaMySQLFirstWriteTable, "INSERT", false, false},
		{scyllaMySQLOrdinaryReturnTable, "UPDATE", false, false},
		{scyllaMySQLActivationBaselineTable, "DELETE", false, false},
		{scyllaMySQLReverseNativeTable, "SELECT", false, false},
	} {
		if slices.Contains(api[tc.table], tc.privilege) != tc.api || slices.Contains(worker[tc.table], tc.privilege) != tc.worker {
			t.Errorf("incorrect role scope for %s on %s", tc.privilege, tc.table)
		}
	}
	if !exactScyllaFirstWriteTableGrants(manifest.API, api) || !exactScyllaFirstWriteTableGrants(manifest.Worker, worker) ||
		exactScyllaFirstWriteTableGrants(manifest.API, worker) || exactScyllaFirstWriteTableGrants(manifest.Worker, api) {
		t.Fatal("role identity did not bind distinct grants")
	}
	extra := maps.Clone(api)
	extra[scyllaMySQLFirstWriteTable] = []string{"INSERT", "SELECT"}
	if exactScyllaFirstWriteTableGrants(manifest.API, extra) {
		t.Fatal("accepted write access to the release journal")
	}
	delete(worker, "runner_tasks")
	if exactScyllaFirstWriteTableGrants(manifest.Worker, worker) {
		t.Fatal("accepted missing Worker task grants")
	}
}

func firstWriteTestCatalog() []string {
	return slices.Concat(slices.Sorted(maps.Keys(firstWriteSharedMutations)), slices.Sorted(maps.Keys(firstWriteAPIMutations)),
		slices.Sorted(maps.Keys(firstWriteWorkerMutations)), []string{"users", "api_tokens"})
}

func TestScyllaMySQLFirstWriteCheckpointGrantsAreBoundToWorker(t *testing.T) {
	ordinary, baseline := testScyllaMySQLOrdinaryReturnBaseline(t)
	decision, err := makeScyllaMySQLOrdinaryReturnDecision(ordinary, baseline)
	if err != nil {
		t.Fatal(err)
	}
	catalog := append(firstWriteTestCatalog(), "run_workspace_checkpoints", "run_workspace_checkpoint_chunks")
	intent := ScyllaMySQLFirstWriteGrantIntent{Ordinary: ordinary, CatalogTables: catalog,
		VerifiedDecisionSHA256: testScyllaReceiptHash(t, decision)}
	legacy, err := PlanScyllaMySQLFirstWriteGrants(intent, decision)
	if err != nil {
		t.Fatal(err)
	}
	intent.WorkspaceCheckpoints = true
	enabled, err := PlanScyllaMySQLFirstWriteGrants(intent, decision)
	if err != nil {
		t.Fatal(err)
	}
	if legacy.Manifest.WorkspaceCheckpoints || !enabled.Manifest.WorkspaceCheckpoints || legacy.ManifestSHA256 == enabled.ManifestSHA256 {
		t.Fatal("checkpoint grant policy is not bound to a distinct verified manifest")
	}
	find := func(role ScyllaMySQLFirstWriteRoleGrants, table string) []string {
		for _, grant := range role.Tables {
			if grant.Table == table {
				return grant.Privileges
			}
		}
		return nil
	}
	for table, privileges := range map[string][]string{
		"run_workspace_checkpoints":       {"INSERT", "SELECT", "UPDATE"},
		"run_workspace_checkpoint_chunks": {"DELETE", "INSERT", "SELECT"},
	} {
		if !slices.Equal(find(enabled.Manifest.Worker, table), privileges) ||
			!slices.Equal(find(enabled.Manifest.API, table), []string{"SELECT"}) ||
			!slices.Equal(find(legacy.Manifest.Worker, table), []string{"SELECT"}) {
			t.Errorf("unexpected checkpoint privileges for %s", table)
		}
	}
	intent.CatalogTables = firstWriteTestCatalog()
	if _, err := PlanScyllaMySQLFirstWriteGrants(intent, decision); err == nil {
		t.Fatal("enabled checkpoint profile accepted an incomplete catalog")
	}
}
