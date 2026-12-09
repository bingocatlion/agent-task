// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"reflect"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaPackedTaskArchiveRefusesLegacyFormatAndRestoresGuard(t *testing.T) {
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	legacy, err := store.Read(ctx, key.Tenant)
	if err != nil || legacy.head.packed {
		t.Fatalf("expected a legacy root before the first packed task: %+v, %v", legacy.head, err)
	}
	created, err := store.CreateRuntimeTasks(ctx, taskBatch(key, testAgentBearer, "switch-format"))
	if err != nil {
		t.Fatal(err)
	}
	view, err := store.Read(ctx, key.Tenant)
	if err != nil || !view.head.packed {
		t.Fatalf("packed task did not change the publication format: %+v, %v", view.head, err)
	}
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil || archive.FormatVersion != packedTenantArchiveFormat {
		t.Fatalf("packed content was exported under format %d: %v", archive.FormatVersion, err)
	}
	mislabelled := archive
	mislabelled.FormatVersion = tenantArchiveFormat
	mislabelled.ManifestSHA256, err = mislabelled.manifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	destination := &TenantStore{db: newMemoryTenantBackend()}
	if _, err := destination.RestoreTenantArchive(ctx, mislabelled); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("legacy archive header accepted a packed task: %v", err)
	}
	refreshed, err := destination.RestoreTenantArchive(ctx, archive)
	if err != nil || !refreshed.head.packed {
		t.Fatalf("restore did not reproduce the format guard: %+v, %v", refreshed.head, err)
	}
	page, err := destination.ReadRuntimeProjectEvents(ctx, key, testAgentBearer, 0, true)
	if err != nil || len(page.Items) != 1 || page.Items[0].TaskID != created[0].ID {
		t.Fatalf("restored packed task event: %+v, %v", page, err)
	}
}

func TestScyllaTaskCreationBlocksPreserveLegacyEventsAndReplay(t *testing.T) {
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	old, err := store.CreateRuntimeTasks(ctx, taskBatch(key, testAgentBearer, "legacy-event"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = runRuntimeMutation(ctx, store, key.Tenant, func(tx *runtimeMutation) (bool, error) {
		project, err := projectRecord(ctx, tx.snapshot, key.Project)
		if err != nil {
			return false, err
		}
		events, err := readProjectEvents(ctx, tx.snapshot, project, 0, 1)
		if err != nil {
			return false, err
		}
		if err := tx.put(eventKey(key.Project, 1), events[0]); err != nil {
			return false, err
		}
		tx.changes = append(tx.changes, Mutation{Key: taskCreationEventBlockKey(key.Project, 0), Delete: true})
		project.TaskEventPagesFrom = 0
		return true, tx.put("project/"+key.Project, project)
	})
	if err != nil {
		t.Fatal(err)
	}
	input := taskBatch(key, testAgentBearer, "blocked-events")
	input.Drafts = append(input.Drafts, storage.RuntimeTaskDraft{Ref: "second", Title: "Keep the other event"})
	created, err := store.CreateRuntimeTasks(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	updatedTitle := "Update after the original receipt"
	_, err = store.UpdateRuntimeTask(ctx, storage.RuntimeTaskUpdate{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess:      storage.TaskAccess{ProjectKey: key, TaskID: created[0].ID, Credential: testAgentBearer},
		ExpectedVersion: created[0].Version,
	}, Title: &updatedTitle})
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := store.CreateRuntimeTasks(ctx, input); err != nil || !reflect.DeepEqual(rows, created) {
		t.Fatalf("replay changed the original results: %+v, %v", rows, err)
	}
	page, err := store.ReadRuntimeProjectEvents(ctx, key, testAgentBearer, 0, true)
	if err != nil || page.Next != 4 || len(page.Items) != 4 || page.Items[0].TaskID != old[0].ID ||
		page.Items[1].TaskID != created[0].ID || page.Items[2].TaskID != created[1].ID || page.Items[3].Kind == "task_created" {
		t.Fatalf("mixed event stream lost order or events: %+v, %v", page, err)
	}
	if err := store.RebuildRuntimeTaskIndex(ctx, key, testOwnerBearer); err != nil {
		t.Fatal(err)
	}
	view, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := view.Get(ctx, eventKey(key.Project, 2)); err != nil || found {
		t.Fatalf("packed task was also written to an individual event leaf: %v, %v", found, err)
	}
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil || len(projected.Projects) == 0 || !reflect.DeepEqual(projected.Projects[0].Events, page.Items) {
		t.Fatalf("archive projection changed the original event stream: %+v, %v", projected.Projects, err)
	}
}
