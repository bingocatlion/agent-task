// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"testing"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile/codec"
)

func TestScyllaPlanPreservesTaskIdentityAndClaimOrderOnReimport(t *testing.T) {
	// given
	_, store, project, _ := runtimeFixture(t)
	in := checklistImport(t, project, "rollout", "- [x] 1.1 Prepare\n- [ ] 1.2 Deploy\n- [ ] 1.3 Verify\n", true)

	// when
	first, err := store.ImportRuntimePlan(t.Context(), in)
	if err != nil || len(first) != 3 || first[0].Status != "done" || first[0].SyncStatus != "synced" ||
		first[1].Status != "todo" || len(first[1].Dependencies) != 1 || first[1].Dependencies[0].ID != first[0].ID {
		t.Fatalf("initial checklist projection: %+v %v", first, err)
	}
	lease, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: project, Change: in.Change, Credential: testAgentBearer})
	if err != nil || lease == nil || lease.TaskID != first[1].ID {
		t.Fatalf("queue did not find the first ready imported task: %+v %v", lease, err)
	}
	in.Entries[1].Done = true
	second, err := store.ImportRuntimePlan(t.Context(), in)

	// then
	if err != nil || len(second) != 3 || second[1].ID != first[1].ID || second[1].Status != "doing" ||
		second[1].Version != lease.Version || second[2].Dependencies[0].Satisfied {
		t.Fatalf("reimport changed runtime authority: %+v %v", second, err)
	}
	in.Entries[1].Fingerprint = codec.Digest("edited")
	_, err = store.ImportRuntimePlan(t.Context(), in)
	assertRuntimeFault(t, err, "CONFLICT")
	in.Entries[1].Fingerprint = codec.Digest("\x001.2 Deploy")
	in.Entries[1].Dependencies = nil
	_, err = store.ImportRuntimePlan(t.Context(), in)
	assertRuntimeFault(t, err, "CONFLICT")

	plans, err := store.ListRuntimePlans(t.Context(), project, testAgentBearer, in.Change)
	if err != nil || len(plans) != 1 || plans[0].Change != in.Change || plans[0].TaskCount != 3 {
		t.Fatalf("failed imports changed the published plan: %+v %v", plans, err)
	}
}

func TestScyllaPlanResolvesCrossChangeDependenciesWithinProject(t *testing.T) {
	// given
	_, store, project, other := runtimeFixture(t)
	ctx := t.Context()
	prerequisite := checklistImport(t, other, "prepare", "- [x] 1.1 Build\n", false)
	if _, err := store.ImportRuntimePlan(ctx, prerequisite); err != nil {
		t.Fatal(err)
	}
	in := checklistImport(t, project, "deploy", "- [ ] 2.1 Deploy\n- [ ] 2.2 Verify\n", false)
	in.Entries[1].Dependencies = []string{"prepare/1.1"}

	// when
	_, err := store.ImportRuntimePlan(ctx, in)
	assertRuntimeFault(t, err, "VALIDATION")
	plans, err := store.ListRuntimePlans(ctx, project, testOwnerBearer, "")
	if err != nil || len(plans) != 0 {
		t.Fatalf("failed import published its plan: %+v %v", plans, err)
	}
	lease, err := store.Claim(ctx, storage.TaskClaimCommand{ProjectKey: project, Credential: testAgentBearer})
	if err != nil || lease != nil {
		t.Fatalf("failed import left a task visible to the queue: %+v %v", lease, err)
	}
	prerequisite.ProjectKey = project
	prior, err := store.ImportRuntimePlan(ctx, prerequisite)
	if err != nil || len(prior) != 1 {
		t.Fatalf("import prerequisite: %+v %v", prior, err)
	}
	rows, err := store.ImportRuntimePlan(ctx, in)

	// then
	if err != nil || len(rows) != 2 || len(rows[1].Dependencies) != 1 ||
		rows[1].Dependencies[0].ID != prior[0].ID || !rows[1].Dependencies[0].Satisfied {
		t.Fatalf("cross-change prerequisite was not resolved to the local task: %+v %v", rows, err)
	}
}

func checklistImport(t *testing.T, project storage.ProjectKey, change, raw string, sequential bool) storage.RuntimePlanImport {
	t.Helper()
	items, err := codec.Parse([]byte(raw), sequential)
	if err != nil {
		t.Fatal(err)
	}
	in := storage.RuntimePlanImport{ProjectKey: project, Credential: testOwnerBearer, Change: change}
	for _, item := range items {
		in.Entries = append(in.Entries, item.Entry)
	}
	return in
}
