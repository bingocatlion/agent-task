// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaRuntimeArchivePreservesTaskOrderAndIdentifiesUnmappedAuthority(t *testing.T) {
	// given
	_, store, key, other := runtimeFixture(t)
	ctx := t.Context()
	in := taskBatch(key, testAgentBearer, "create-for-archive")
	in.Drafts = append(in.Drafts, storage.RuntimeTaskDraft{Ref: "second", Title: "Verify", DependsRefs: []string{"task"}})
	items, err := store.CreateRuntimeTasks(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	view, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// when
	got, err := ProjectRuntimeArchive(ctx, archive)

	// then
	if err != nil || got.Tenant != key.Tenant || got.Root != archive.Root || len(got.Projects) != 2 {
		t.Fatalf("missing source scope: %+v %v", got, err)
	}
	project := got.Projects[0]
	if project.Project.ID != key.Project || got.Projects[1].Project.ID != other.Project || project.Cursor != 2 ||
		len(project.Events) != 2 || len(project.Tasks) != len(items) {
		t.Fatalf("project stream or task inventory differs: %+v", project)
	}
	for index, task := range project.Tasks {
		if !reflect.DeepEqual(task.RuntimeTask, items[index]) || task.CreatedCursor != int64(index+1) {
			t.Fatalf("task order, fields or dependency lost: %+v", task)
		}
	}
	if len(got.Authority.Credentials) != 2 || len(got.Authority.Grants) != 1 || len(got.History.CommandReceipts) != 1 {
		t.Fatalf("projection silently discarded protected or replay state: %+v", got.Unmapped)
	}
	archive.Nodes = archive.Nodes[1:]
	if _, err := ProjectRuntimeArchive(ctx, archive); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("projection accepted a graph with a missing node: %v", err)
	}
}

func TestScyllaRuntimeArchivePreservesImportedChecklistOrderAndRepoBinding(t *testing.T) {
	// given
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	repository := storage.RuntimeRepository{Project: key.Project, ID: "repo", Remote: "git.example.test/team/mantis", OpenSpecRoot: "openspec"}
	if _, err := store.LinkRuntimeRepository(ctx, key, testOwnerBearer, repository); err != nil {
		t.Fatal(err)
	}
	in := checklistImport(t, key, "deploy", "- [x] 1.1 Build\n- [ ] 1.2 Verify\n", true)
	in.RepositoryID, in.Digest = repository.ID, strings.Repeat("a", 64)
	tasks, err := store.ImportRuntimePlan(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ImportRuntimePlan(ctx, in); err != nil {
		t.Fatal(err)
	}
	view, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// when
	got, err := ProjectRuntimeArchive(ctx, archive)

	// then
	if err != nil || len(got.Projects) != 2 {
		t.Fatalf("could not project imported checklist: %+v %v", got, err)
	}
	project := got.Projects[0]
	if len(project.Plans) != 1 || project.Plans[0].RepositoryID != repository.ID || project.Plans[0].InputSHA256 != in.Digest ||
		!reflect.DeepEqual(project.Repositories, []storage.RuntimeRepository{repository}) || len(project.Tasks) != 2 {
		t.Fatalf("plan lost repository or task data: %+v", project)
	}
	if len(got.History.Checklist) != 2 || got.History.Checklist[0].TaskID != tasks[0].ID ||
		got.History.Checklist[0].Fingerprint != in.Entries[0].Fingerprint || got.Unmapped["plan-task"] != 0 {
		t.Fatal("checklist entry identities or fingerprints were not captured")
	}
	for i, task := range project.Tasks {
		if task.ID != tasks[i].ID || task.CreatedCursor != project.Tasks[0].CreatedCursor || task.Ordinal != i {
			t.Fatalf("checklist order changed: %+v", project.Tasks)
		}
	}
}

func TestScyllaRuntimeArchiveRejectsSemanticallyCorruptGraph(t *testing.T) {
	for _, scenario := range []string{"missing event", "misrouted task"} {
		t.Run(scenario, func(t *testing.T) {
			// given
			_, store, key, other := runtimeFixture(t)
			ctx := t.Context()
			batch, err := store.CreateRuntimeTasks(ctx, taskBatch(key, testAgentBearer, "archive-integrity"))
			if err != nil {
				t.Fatal(err)
			}
			view, err := store.Read(ctx, key.Tenant)
			if err != nil {
				t.Fatal(err)
			}
			change := Mutation{Key: taskCreationEventBlockKey(key.Project, 0), Delete: true}
			if scenario == "misrouted task" {
				body, found, err := view.Get(ctx, taskRecordKey(key.Project, batch[0].ID))
				if err != nil || !found {
					t.Fatalf("task fixture missing: %t %v", found, err)
				}
				change = Mutation{Key: taskRecordKey(other.Project, batch[0].ID), Value: body}
			}
			changed, err := view.Apply(ctx, []Mutation{change})
			if err != nil {
				t.Fatal(err)
			}
			archive, err := changed.ExportTenantArchive(ctx)
			if err != nil {
				t.Fatal(err)
			}

			// when
			_, projectErr := ProjectRuntimeArchive(ctx, archive)

			// then
			if !errors.Is(projectErr, ErrNodeIntegrity) {
				t.Fatalf("semantic corruption passed graph projection: %v", projectErr)
			}
		})
	}
}

func TestScyllaRuntimeArchiveRejectsBrokenMigrationReferences(t *testing.T) {
	// given
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	binding := storage.RuntimeRepository{Project: key.Project, ID: "repo", Remote: "git.example.test/team/mantis", OpenSpecRoot: "openspec"}
	if _, err := store.LinkRuntimeRepository(ctx, key, testOwnerBearer, binding); err != nil {
		t.Fatal(err)
	}
	in := checklistImport(t, key, "deploy", "- [x] 1.1 Build\n- [ ] 1.2 Verify\n", true)
	in.RepositoryID, in.Digest = binding.ID, strings.Repeat("b", 64)
	tasks, err := store.ImportRuntimePlan(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	view, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	value := func(record any) []byte {
		body, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	row := tasks[1]
	taskWithoutPlan := row
	taskWithoutPlan.Change = "missing-plan"
	danglingDependency := row
	danglingDependency.Dependencies = []storage.RuntimeDependency{{ID: "missing-task"}}
	malformedRepo := binding
	malformedRepo.OpenSpecRoot = "../other"
	plan, found, err := record[runtimePlan](ctx, view, runtimePlanKey(key.Project, in.Change))
	if err != nil || !found {
		t.Fatalf("missing fixture plan: %t %v", found, err)
	}
	plan.RepositoryID = "missing-repo"

	for _, test := range []struct {
		name   string
		change Mutation
	}{
		{"project record placed under another ID", Mutation{Key: "project/unknown", Value: value(runtimeProject{RuntimeProject: storage.RuntimeProject{ID: key.Project, UnblockOn: "done"}})}},
		{"task without valid project", Mutation{Key: taskRecordKey("unknown", row.ID), Value: value(row)}},
		{"malformed typed plan", Mutation{Key: runtimePlanKey(key.Project, in.Change), Value: []byte("[]")}},
		{"unsafe repository root", Mutation{Key: repositoryKey(key.Project, binding.ID), Value: value(malformedRepo)}},
		{"missing plan referenced by a task", Mutation{Key: taskRecordKey(key.Project, row.ID), Value: value(taskWithoutPlan)}},
		{"missing prerequisite", Mutation{Key: taskRecordKey(key.Project, row.ID), Value: value(danglingDependency)}},
		{"missing repository referenced by a plan", Mutation{Key: runtimePlanKey(key.Project, in.Change), Value: value(plan)}},
		{"import event with missing order", Mutation{Key: checklistBatchKey(key.Project, 1), Delete: true}},
		{"orphan import ordering record", Mutation{Key: checklistBatchKey(key.Project, 2), Value: value([]string{row.ID})}},
		{"duplicate task placement", Mutation{Key: checklistBatchKey(key.Project, 1), Value: value([]string{row.ID, row.ID})}},
	} {
		t.Run(test.name, func(t *testing.T) {
			target := &TenantStore{db: newMemoryTenantBackend()}
			base, err := target.RestoreTenantArchive(t.Context(), archive)
			if err != nil {
				t.Fatal(err)
			}
			changed, err := base.Apply(t.Context(), []Mutation{test.change})
			if err != nil {
				t.Fatal(err)
			}
			corrupt, err := changed.ExportTenantArchive(t.Context())
			if err != nil {
				t.Fatal(err)
			}

			// when
			projection, err := ProjectRuntimeArchive(t.Context(), corrupt)

			// then
			if !errors.Is(err, ErrNodeIntegrity) || len(projection.Projects) != 0 {
				t.Fatalf("invalid projection escaped the migration boundary: %v", err)
			}
		})
	}
}
