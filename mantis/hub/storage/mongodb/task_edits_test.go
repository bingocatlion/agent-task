// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile/codec"
)

func TestMongoDependencyCycleChecksOnlyEffectiveProjectEdges(t *testing.T) {
	target, prior := claimFixtureRow("task-a", "todo"), claimFixtureRow("task-b", "todo")
	in := storage.RuntimeTaskDependencyEdit{RuntimeTaskEdit: taskEditFixture(target), PrerequisiteID: prior.ID.Task, Enabled: true}
	ok := mongoWriteAccepted()
	replies := append(ownerReviewFence(), findTasksReply(receiptCollection), findTasksReply(taskCollection, target),
		findTasksReply(taskCollection, prior), findTasksReply(dependencyCollection), findTasksReply(taskCollection, bson.M{"cycle": true}), ok)
	store, commands := mockTaskStore(t, replies...)
	_, err := store.EditRuntimeTaskDependency(t.Context(), in)
	assertClaimFault(t, err, "DEPENDENCY_CYCLE")
	stages, err := (*commands)[7].Command.Lookup("pipeline").Array().Values()
	if err != nil || len(stages) != 4 || (*commands)[8].CommandName != "abortTransaction" {
		t.Fatal("transitive dependency cycle did not abort before mutation")
	}
	matches := stages[2].Document().Lookup("$graphLookup", "restrictSearchWithMatch").Document()
	if matches.Lookup("_id.tenant").StringValue() != claimProject.Tenant ||
		matches.Lookup("_id.project").StringValue() != claimProject.Project || !matches.Lookup("disabled", "$ne").Boolean() {
		t.Fatal("dependency traversal was not limited to active edges in its tenant and project")
	}
}

func TestMongoChecklistDependencyOverrideSurvivesReimport(t *testing.T) {
	target, prior := claimFixtureRow("task-b", "todo"), claimFixtureRow("task-a", "done")
	for i, row := range []*taskDocument{&prior, &target} {
		row.Value.Change, row.Value.Source = "feature", "openspec"
		row.Value.Key, row.Value.Title = []string{"1.1", "1.2"}[i], "Checklist task"
		row.Fingerprint = strings.Repeat([]string{"a", "b"}[i], 64)
	}
	in := storage.RuntimeTaskDependencyEdit{RuntimeTaskEdit: taskEditFixture(target), PrerequisiteID: prior.ID.Task}
	edge := dependencyEdge{ID: dependencyID{TaskRef: target.ID, Prerequisite: prior.ID.Task}, Source: "openspec"}
	ok := mongoWriteAccepted()
	replies := append(ownerReviewFence(), findTasksReply(receiptCollection), findTasksReply(taskCollection, target),
		findTasksReply(taskCollection, prior), findTasksReply(dependencyCollection, edge), ok, ok, ok, ok, ok,
		findTasksReply(dependencyCollection), ok, ok)
	store, commands := mockTaskStore(t, replies...)
	out, err := store.EditRuntimeTaskDependency(t.Context(), in)
	if err != nil || out.Version != target.Value.Version+1 || len(out.Dependencies) != 0 {
		t.Fatalf("could not disable the source edge: %+v (%v)", out, err)
	}
	fields := mongoUpdateFields(t, (*commands)[7].Command)
	event := handoffReceiptFromInsert[eventDocument](t, (*commands)[11].Command)
	if !fields.Lookup("$set", "disabled").Boolean() || fields.Lookup("$set", "source").Type != 0 ||
		event.Value.Kind != "dependency_removed" {
		t.Fatal("dependency removal did not preserve the source edge")
	}
	edge.Disabled = true
	target.Value = out
	plan := planDocument{ID: planID{Scope: target.ID.Scope, Change: target.Value.Change}}
	imported := storage.RuntimePlanImport{ProjectKey: claimProject, Credential: in.Credential, Change: target.Value.Change,
		Entries: []codec.Entry{
			{Key: prior.Value.Key, Title: prior.Value.Title, Fingerprint: prior.Fingerprint, Done: true},
			{Key: target.Value.Key, Title: target.Value.Title, Fingerprint: target.Fingerprint, Dependencies: []string{prior.Value.Key}},
		},
	}
	store, commands = mockTaskStore(t, append(ownerReviewFence(), findTasksReply(planCollection, plan),
		findTasksReply(taskCollection, prior, target), findTasksReply(dependencyCollection, edge), findTasksReply(dependencyCollection),
		ok, ok, ok, ok)...)
	rows, err := store.ImportRuntimePlan(t.Context(), imported)
	if err != nil || len(rows) != 2 || rows[1].Version != out.Version || len(rows[1].Dependencies) != 0 {
		t.Fatalf("checklist replay resurrected the disabled dependency: %+v (%v)", rows, err)
	}
	if (*commands)[5].Command.Lookup("filter", "source").StringValue() != "openspec" ||
		(*commands)[5].Command.Lookup("filter", "disabled").Type != 0 ||
		!(*commands)[6].Command.Lookup("filter", "disabled", "$ne").Boolean() {
		t.Fatal("reimport did not distinguish source declarations from effective prerequisites")
	}
}

func TestMongoReorderMovesImportedSlotsAndVersionsEveryAffectedTask(t *testing.T) {
	first, second, third := claimFixtureRow("task-a", "todo"), claimFixtureRow("task-b", "todo"), claimFixtureRow("task-c", "todo")
	for i, task := range []*taskDocument{&first, &second, &third} {
		task.Value.Change, task.Position, task.Ordinal = "feature", 7, i+1
	}
	in := storage.RuntimeTaskReorder{RuntimeTaskEdit: taskEditFixture(third), AnchorID: first.ID.Task,
		ExpectedAnchorVersion: first.Value.Version, Side: "before"}
	ok := mongoWriteAccepted()
	groupUpdated := bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 3}, {Key: "nModified", Value: 3}}
	start := append(ownerReviewFence(), findTasksReply(receiptCollection), findTasksReply(taskCollection, third), findTasksReply(taskCollection, first))
	store, commands := mockTaskStore(t, append(start[:6:6], findTasksReply(taskCollection, first, second, third),
		groupUpdated, ok, ok, findTasksReply(dependencyCollection), ok, ok)...)
	out, err := store.ReorderRuntimeTask(t.Context(), in)
	if err != nil || out.Version != third.Value.Version+1 || (*commands)[12].CommandName != "commitTransaction" {
		t.Fatalf("could not reorder imported task: %+v (%v)", out, err)
	}
	changes, err := (*commands)[7].Command.Lookup("updates").Array().Values()
	if err != nil || len(changes) != 3 {
		t.Fatalf("expected a single batch versioning all moved slots: %v", err)
	}
	want := map[string]int64{"task-c": 1, "task-a": 2, "task-b": 3}
	for _, raw := range changes {
		update := raw.Document()
		id := update.Lookup("q", "_id", "task").StringValue()
		if update.Lookup("u", "$set", "ordinal").AsInt64() != want[id] || update.Lookup("u", "$set", "position").AsInt64() != 7 ||
			update.Lookup("u", "$inc", "value.version").AsInt64() != 1 {
			t.Fatal("reorder changed a compound slot or failed to increment a moved row's version")
		}
		delete(want, id)
	}
	if len(want) != 0 {
		t.Fatal("reorder failed to persist all moved slots")
	}
	in.ExpectedAnchorVersion++
	store, commands = mockTaskStore(t, append(start[:6:6], ok)...)
	_, err = store.ReorderRuntimeTask(t.Context(), in)
	assertClaimFault(t, err, "VERSION_CONFLICT")
	if (*commands)[6].CommandName != "abortTransaction" {
		t.Fatal("stale anchor version reached reorder")
	}
}
