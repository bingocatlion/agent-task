// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaTaskOrderControlsBoardAndClaimsAndSurvivesRebuild(t *testing.T) {
	db, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	plan := checklistImport(t, key, "queue-order", "- [ ] 1.1 First\n- [ ] 1.2 Independent\n- [ ] 1.3 Last\n", false)
	rows, err := store.ImportRuntimePlan(ctx, plan)
	if err != nil || len(rows) != 3 {
		t.Fatalf("import ordered tasks: %v", err)
	}
	blocked := "blocked"
	middle, err := store.UpdateRuntimeTask(ctx, storage.RuntimeTaskUpdate{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess:      storage.TaskAccess{ProjectKey: key, TaskID: rows[1].ID, Credential: testOwnerBearer},
		ExpectedVersion: rows[1].Version}, Status: &blocked})
	if err != nil {
		t.Fatal(err)
	}
	in := storage.RuntimeTaskReorder{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess:      storage.TaskAccess{ProjectKey: key, TaskID: rows[2].ID, Credential: testAgentBearer},
		ExpectedVersion: rows[2].Version, RequestID: "move-once", InputSHA256: strings.Repeat("f", 64)},
		AnchorID: rows[0].ID, ExpectedAnchorVersion: rows[0].Version, Side: "before"}
	stale := in
	stale.ExpectedAnchorVersion++
	_, err = store.ReorderRuntimeTask(ctx, stale)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")

	db.loseCASReply = true
	moved, err := store.ReorderRuntimeTask(ctx, in)
	if err != nil || moved.ID != rows[2].ID || moved.Version != rows[2].Version+1 {
		t.Fatalf("reconcile published reorder: %+v, %v", moved, err)
	}
	peer := &TenantStore{db: db}
	replay, err := peer.ReorderRuntimeTask(ctx, in)
	if err != nil || !reflect.DeepEqual(moved, replay) {
		t.Fatalf("reorder retry advanced the original result: %+v, %v", replay, err)
	}
	board, err := peer.SnapshotRuntimeProject(ctx, key, testAgentBearer)
	assertReorderedBoard(t, board, err, moved, middle, rows[0])
	noChange := in
	noChange.RequestID, noChange.ExpectedVersion, noChange.ExpectedAnchorVersion = "already-first", moved.Version, rows[0].Version+1
	noChange.InputSHA256 = strings.Repeat("e", 64)
	same, err := peer.ReorderRuntimeTask(ctx, noChange)
	if err != nil || !reflect.DeepEqual(moved, same) {
		t.Fatalf("no-op reorder changed the task: %+v, %v", same, err)
	}
	if err := peer.RebuildRuntimeTaskIndex(ctx, key, testOwnerBearer); err != nil {
		t.Fatal(err)
	}
	board, err = store.SnapshotRuntimeProject(ctx, key, testAgentBearer)
	assertReorderedBoard(t, board, err, moved, middle, rows[0])
	lease, err := peer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: key, Credential: testAgentBearer, Change: plan.Change})
	if err != nil || lease == nil || lease.TaskID != moved.ID {
		t.Fatalf("claim-next ignored the effective queue order: %+v, %v", lease, err)
	}
}

func TestScyllaQueueHistoryAcrossPagesPreservesCreationCoordinates(t *testing.T) {
	_, store, key, _ := runtimeFixture(t)
	ctx := t.Context()
	in := taskBatch(key, testOwnerBearer, "cross-page-queue")
	for i := range taskPositionPageSize + 1 {
		id := fmt.Sprintf("after-%d", i)
		in.Drafts = append(in.Drafts, storage.RuntimeTaskDraft{Ref: id, Title: id})
	}
	rows, err := store.CreateRuntimeTasks(ctx, in)
	if err != nil || len(rows) != taskPositionPageSize+2 {
		t.Fatalf("create cross-page tasks: %v", err)
	}
	last := rows[len(rows)-1]
	moved, err := store.ReorderRuntimeTask(ctx, storage.RuntimeTaskReorder{RuntimeTaskEdit: storage.RuntimeTaskEdit{
		TaskAccess:      storage.TaskAccess{ProjectKey: key, TaskID: last.ID, Credential: testOwnerBearer},
		ExpectedVersion: last.Version, RequestID: "move-across-pages", InputSHA256: strings.Repeat("f", 64)},
		AnchorID: rows[0].ID, ExpectedAnchorVersion: rows[0].Version, Side: "before"})
	if err != nil || moved.Version != last.Version+1 {
		t.Fatalf("cross-page reorder: %v", err)
	}
	if err := store.RebuildRuntimeTaskIndex(ctx, key, testOwnerBearer); err != nil {
		t.Fatalf("rebuild a queue movement across pages: %v", err)
	}
	archive := runtimeExecutionTestArchive(t, store, key)
	image, err := ProjectRuntimeArchive(ctx, archive)
	if err != nil || len(image.Projects) != 2 || image.Indexes[taskDirectoryFamily].Stale != 0 || len(image.Unmapped) != 0 {
		t.Fatalf("projected queue disagreed with the directory: %v", err)
	}
	tasks := image.Projects[0].Tasks
	if len(tasks) != len(rows) || tasks[0].ID != last.ID || tasks[0].CreatedCursor != int64(len(rows)) ||
		tasks[len(tasks)-1].ID != rows[len(rows)-2].ID {
		t.Fatal("cross-page archive lost order or creation coordinates")
	}
	root, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	page := taskOrderPageKey(taskOrderKey(key.Project, int64(len(rows)+1)), taskOrderPageSize)
	if _, err := root.Apply(ctx, []Mutation{{Key: page, Delete: true}}); err != nil {
		t.Fatal(err)
	}
	if err := store.RebuildRuntimeTaskIndex(ctx, key, testOwnerBearer); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("rebuild accepted an incomplete order change: %v", err)
	}
	_, err = ProjectRuntimeArchive(ctx, runtimeExecutionTestArchive(t, store, key))
	if !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("cross-engine projection accepted an incomplete order change: %v", err)
	}
}

func assertReorderedBoard(t *testing.T, board storage.RuntimeProjectSnapshot, err error, moved, middle, anchor storage.RuntimeTask) {
	t.Helper()
	if err != nil || len(board.Tasks) != 3 || board.Cursor != 3 {
		t.Fatalf("board did not publish one reorder event: %+v, %v", board, err)
	}
	for i, want := range []storage.RuntimeTask{moved, middle, anchor} {
		version := want.Version
		if i == 2 {
			version++
		}
		if board.Tasks[i].ID != want.ID || board.Tasks[i].Version != version {
			t.Fatalf("board slot %d has wrong task or revision: %+v", i, board.Tasks[i])
		}
	}
}
