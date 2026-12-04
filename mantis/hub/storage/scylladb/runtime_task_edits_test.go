// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaTaskEditPublishesOnlyTheWinnerAndReplaysItsVersion(t *testing.T) {
	db, store, key, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	task := createLeaseTask(t, store, key)
	title := "Build and verify"
	labels := []string{"verify", "build", "verify"}
	in := storage.RuntimeTaskUpdate{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess:      storage.TaskAccess{ProjectKey: key, TaskID: task.ID, Credential: testAgentBearer},
		ExpectedVersion: task.Version, RequestID: "edit-once", InputSHA256: strings.Repeat("a", 64)},
		Title: &title, Labels: &labels}
	loser := in
	loser.RequestID, loser.InputSHA256 = "concurrent-edit", strings.Repeat("b", 64)
	otherTitle := "Stale title"
	loser.Title = &otherTitle
	var first storage.RuntimeTask
	db.beforeCAS = func() {
		db.beforeCAS = nil
		var err error
		first, err = peer.UpdateRuntimeTask(ctx, in)
		if err != nil || first.Title != title || first.Version != task.Version+1 || !slices.Equal(first.Labels, []string{"build", "verify"}) {
			t.Fatalf("winning edit: %+v, %v", first, err)
		}
	}
	_, err := store.UpdateRuntimeTask(ctx, loser)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")

	replayed, err := store.UpdateRuntimeTask(ctx, in)
	if err != nil || !reflect.DeepEqual(replayed, first) {
		t.Fatalf("edit replay did not return the first version: %+v, %v", replayed, err)
	}
	changed := in
	changed.InputSHA256 = strings.Repeat("c", 64)
	_, err = store.UpdateRuntimeTask(ctx, changed)
	assertRuntimeFault(t, err, "CONFLICT")

	noChange := in
	noChange.ExpectedVersion, noChange.RequestID = first.Version, "unchanged-metadata"
	unchanged, err := store.UpdateRuntimeTask(ctx, noChange)
	if err != nil || !reflect.DeepEqual(unchanged, first) {
		t.Fatalf("unchanged values advanced the version: %+v, %v", unchanged, err)
	}

	status, humanOnly := "blocked", true
	route := storage.RuntimeTaskUpdate{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess: in.TaskAccess, ExpectedVersion: first.Version, RequestID: "route-by-owner", InputSHA256: strings.Repeat("d", 64)},
		Status: &status, HumanOnly: &humanOnly}
	_, err = store.UpdateRuntimeTask(ctx, route)
	assertRuntimeFault(t, err, "FORBIDDEN")
	route.Credential = testOwnerBearer
	routed, err := store.UpdateRuntimeTask(ctx, route)
	if err != nil || routed.Status != "blocked" || !routed.HumanOnly || routed.Version != first.Version+1 {
		t.Fatalf("Owner could not change routing: %+v, %v", routed, err)
	}
	loser.ExpectedVersion = routed.Version
	_, err = store.UpdateRuntimeTask(ctx, loser)
	assertRuntimeFault(t, err, "FORBIDDEN")

	events, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil || len(events.Items) != 3 || events.Items[1].Kind != "task_updated" || events.Items[2].Status != "blocked" {
		t.Fatalf("task edits emitted unexpected events: %+v, %v", events, err)
	}
}

func TestScyllaScopedTaskUpdateBindsTheActualTaskAndForbidsDependencyEdits(t *testing.T) {
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	batch := taskBatch(key, testOwnerBearer, "scoped-edit-tasks")
	batch.Drafts = append(batch.Drafts, storage.RuntimeTaskDraft{Ref: "second", Title: "Verify"})
	rows, err := store.CreateRuntimeTasks(ctx, batch)
	if err != nil || len(rows) != 2 {
		t.Fatalf("create scoped task fixtures: %v", err)
	}
	policy, err := json.Marshal([]storage.CredentialPermission{{Resource: "task", ResourceID: rows[0].ID,
		Action: storage.CredentialTaskUpdate, Channel: storage.CredentialChannelMCP}})
	if err != nil {
		t.Fatal(err)
	}
	change := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: "agent", OwnerCredential: testOwnerBearer,
		NewCredential: "fixture-narrow-task-update", Channel: storage.CredentialChannelMCP, Lifetime: time.Hour, PermissionPolicy: string(policy)}
	if _, err := store.IssueRuntimeCredential(ctx, change); err != nil {
		t.Fatal(err)
	}
	mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	prebound := storage.WithTaskCredentialOperation(mcp, key.Project, rows[0].ID, storage.CredentialTaskUpdate)
	title := "Updated fixture"
	edit := storage.RuntimeTaskUpdate{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess:      storage.TaskAccess{ProjectKey: key, TaskID: rows[1].ID, Credential: change.NewCredential},
		ExpectedVersion: rows[1].Version}, Title: &title}
	_, err = store.UpdateRuntimeTask(prebound, edit)
	assertRuntimeFault(t, err, "FORBIDDEN")
	edit.TaskID, edit.ExpectedVersion = rows[0].ID, rows[0].Version
	_, err = store.EditRuntimeTaskDependency(prebound, storage.RuntimeTaskDependencyEdit{RuntimeTaskEdit: edit.RuntimeTaskEdit,
		PrerequisiteID: rows[1].ID, Enabled: true})
	assertRuntimeFault(t, err, "FORBIDDEN")
	updated, err := store.UpdateRuntimeTask(mcp, edit)
	if err != nil || updated.Version != rows[0].Version+1 || updated.Title != title {
		t.Fatalf("valid scoped update could not edit its bound task: %v", err)
	}
}

func TestScyllaDependencyEditsPreserveChecklistEdgesAndRejectCycles(t *testing.T) {
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	plan := checklistImport(t, key, "dependency-overrides", "- [ ] 1.1 Prepare\n- [ ] 1.2 Build\n", true)
	rows, err := store.ImportRuntimePlan(ctx, plan)
	if err != nil || len(rows) != 2 {
		t.Fatalf("import fixture: %v", err)
	}
	extra := createLeaseTask(t, store, key)
	edit := storage.RuntimeTaskEdit{TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: rows[1].ID, Credential: testAgentBearer},
		ExpectedVersion: rows[1].Version, RequestID: "disable-imported-edge", InputSHA256: strings.Repeat("a", 64)}
	disabled, err := store.EditRuntimeTaskDependency(ctx, storage.RuntimeTaskDependencyEdit{RuntimeTaskEdit: edit, PrerequisiteID: rows[0].ID})
	if err != nil || len(disabled.Dependencies) != 0 || disabled.Version != edit.ExpectedVersion+1 {
		t.Fatalf("disable the checklist prerequisite: %+v, %v", disabled, err)
	}
	edit.ExpectedVersion, edit.RequestID, edit.InputSHA256 = disabled.Version, "add-manual-edge", strings.Repeat("b", 64)
	add := storage.RuntimeTaskDependencyEdit{RuntimeTaskEdit: edit, PrerequisiteID: extra.ID, Enabled: true}
	edited, err := store.EditRuntimeTaskDependency(ctx, add)
	if err != nil || len(edited.Dependencies) != 1 || edited.Dependencies[0].ID != extra.ID || edited.Version != disabled.Version+1 {
		t.Fatalf("add a manual prerequisite: %+v, %v", edited, err)
	}
	reverse := storage.RuntimeTaskDependencyEdit{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: extra.ID, Credential: testAgentBearer}, ExpectedVersion: extra.Version},
		PrerequisiteID: edited.ID, Enabled: true}
	_, err = store.EditRuntimeTaskDependency(ctx, reverse)
	assertRuntimeFault(t, err, "DEPENDENCY_CYCLE")
	_, err = store.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, TaskID: edited.ID, Credential: testAgentBearer})
	assertRuntimeFault(t, err, "DEPS_UNMET")

	reimported, err := store.ImportRuntimePlan(ctx, plan)
	if err != nil || len(reimported) != 2 || len(reimported[1].Dependencies) != 1 || reimported[1].Dependencies[0].ID != extra.ID ||
		reimported[1].Version != edited.Version {
		t.Fatalf("reimport changed the effective graph: %+v, %v", reimported, err)
	}
	replay, err := store.EditRuntimeTaskDependency(ctx, add)
	if err != nil || !reflect.DeepEqual(replay, edited) {
		t.Fatalf("manual edge did not replay its original response: %+v, %v", replay, err)
	}
}
