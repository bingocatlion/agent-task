//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func verifyMongoFrozenTaskReceipts(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	project := storage.ProjectKey{Tenant: "frozen-task-receipts", Project: "tasks"}
	if err := writer.BootstrapRuntimeOwner(ctx, project.Tenant, reconciliationOwner); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.CreateRuntimeProject(ctx, project, reconciliationOwner, "done"); err != nil {
		t.Fatal(err)
	}
	batch := reconciliationBatch(project, "original-frozen-batch", reconciliationOwner, "First", "Second")
	fingerprintReconciliationBatch(t, &batch)
	created, err := writer.CreateRuntimeTasks(ctx, batch)
	if err != nil || len(created) != 2 {
		t.Fatalf("failed to prepare the original batch: %d tasks (%v)", len(created), err)
	}
	worker := createReconciliationAgent(t, writer, project, "receipt-worker")
	revoked := createReconciliationAgent(t, writer, project, "receipt-revoked")
	edit := func(task storage.RuntimeTask, credential, request, title string) storage.RuntimeTaskUpdate {
		access := storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: credential}
		return storage.RuntimeTaskUpdate{
			RuntimeTaskEdit: mongoWriteEdit(access, task.Version, request), Title: &title,
		}
	}
	first := edit(created[0], worker, "first-edit", "First revision")
	original, err := writer.UpdateRuntimeTask(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	later, err := peer.UpdateRuntimeTask(ctx, edit(original, worker, "later-edit", "Later revision"))
	if err != nil {
		t.Fatal(err)
	}
	revokedEdit := edit(created[1], revoked, "revoked-edit", "Revoked worker revision")
	if _, err := writer.UpdateRuntimeTask(ctx, revokedEdit); err != nil {
		t.Fatal(err)
	}
	if err := peer.RevokeRuntimeAgent(ctx, project.Tenant, reconciliationOwner, "receipt-revoked"); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.BeginTenantWriteFreeze(ctx, project.Tenant, reconciliationOwner, "freeze-task-receipts", 1); err != nil {
		t.Fatal(err)
	}
	scope := keyForProject(project)
	laneID := tenantWriteLane(scope)
	before, found, err := peer.readTenantWriteLane(ctx, laneID)
	if err != nil || !found || before.Phase != tenantWriteFrozen {
		t.Fatalf("expected frozen project lane: %+v (%v)", before, err)
	}
	projects := peer.db.Collection(projectCollection)
	filter := bson.D{{Key: "_id", Value: scope}}
	projectBefore, err := projects.FindOne(ctx, filter).Raw()
	if err != nil {
		t.Fatal(err)
	}
	cursor := mongoPlanControlCursor(t, peer, project)
	batchReplay, err := peer.CreateRuntimeTasks(ctx, batch)
	if err != nil || !reflect.DeepEqual(batchReplay, created) {
		t.Fatalf("frozen batch did not return the original ordered response: %v", err)
	}
	replay, err := peer.UpdateRuntimeTask(ctx, first)
	if err != nil || !reflect.DeepEqual(replay, original) {
		t.Fatalf("frozen edit did not return the original response: %v", err)
	}
	conflict := first
	conflict.InputSHA256 = digestCredential("different-edit")
	_, err = peer.UpdateRuntimeTask(ctx, conflict)
	assertClaimFault(t, err, "CONFLICT")
	_, err = peer.UpdateRuntimeTask(ctx, edit(later, worker, "new-edit", "Must not commit"))
	assertClaimFault(t, err, "STORAGE_FROZEN")
	_, err = peer.UpdateRuntimeTask(ctx, revokedEdit)
	assertClaimFault(t, err, "UNAUTHORIZED")
	current, err := peer.ReadRuntimeTask(ctx, first.TaskAccess)
	if err != nil || current.Title != later.Title || current.Version != later.Version {
		t.Fatalf("replay altered the later revision: %q (%v)", current.Title, err)
	}
	after, found, err := peer.readTenantWriteLane(ctx, laneID)
	if err != nil || !found || before != after {
		t.Fatalf("replay changed frozen admission: %+v (%v)", after, err)
	}
	projectAfter, err := projects.FindOne(ctx, filter).Raw()
	if err != nil || !reflect.DeepEqual(projectBefore, projectAfter) {
		t.Fatalf("replay wrote the frozen project document: %v", err)
	}
	assertMongoWorkerEventDelta(t, peer, project, cursor, 0)
}

func verifyMongoWorkerWriteReceipts(t *testing.T, writer, peer *Store) {
	t.Helper()
	t.Run("batch creation keeps the original ordered result", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "batch-reply-loss")
		in := reconciliationBatch(key, "original-batch", reconciliationOwner, "First task", "Second task")
		fingerprintReconciliationBatch(t, &in)
		before := mongoPlanControlCursor(t, peer, key)
		stop := rejectPlanControlCommit(t, writer)
		unknown, err := writer.CreateRuntimeTasks(ctx, in)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		if tasks, err := peer.ListRuntimeTasks(ctx, key, reconciliationOwner, ""); unknown != nil || err != nil || len(tasks) != 0 {
			t.Fatalf("uncommitted create exposed tasks: %d returned, %d stored (%v)", len(unknown), len(tasks), err)
		}
		original := recoverMongoWorkerResult(t, writer, peer, "batch creation", func(s *Store) ([]storage.RuntimeTask, error) {
			return s.CreateRuntimeTasks(ctx, in)
		}, func(tasks []storage.RuntimeTask) {
			if len(tasks) != 2 {
				t.Fatalf("expected two original tasks, got %d", len(tasks))
			}
			input := reconciliationBatch(key, "later-batch", reconciliationOwner, "Third task")
			fingerprintReconciliationBatch(t, &input)
			if _, err := peer.CreateRuntimeTasks(ctx, input); err != nil {
				t.Fatal(err)
			}
		})
		if current, err := peer.ListRuntimeTasks(ctx, key, reconciliationOwner, ""); err != nil ||
			len(current) != 3 || current[0].ID != original[0].ID || current[1].ID != original[1].ID {
			t.Fatalf("recovery changed the later batch or the original order: %d tasks (%v)", len(current), err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 3)
	})
	t.Run("Agent edit keeps the later revision", func(t *testing.T) {
		ctx := t.Context()
		key, rows, worker := mongoWorkerWriteFixture(t, writer, "edit")
		access := storage.TaskAccess{ProjectKey: key, TaskID: rows[0].ID, Credential: worker}
		before := mongoPlanControlCursor(t, peer, key)
		first, later := "First revision", "Later revision"
		in := storage.RuntimeTaskUpdate{RuntimeTaskEdit: mongoWriteEdit(access, rows[0].Version, "first-edit"), Title: &first}
		original := recoverMongoWorkerResult(t, writer, peer, "task edit", func(s *Store) (storage.RuntimeTask, error) {
			return s.UpdateRuntimeTask(ctx, in)
		}, func(saved storage.RuntimeTask) {
			if _, err := peer.UpdateRuntimeTask(ctx, storage.RuntimeTaskUpdate{
				RuntimeTaskEdit: mongoWriteEdit(access, saved.Version, "later-edit"), Title: &later,
			}); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoTaskReceiptUnderProjectLock(t, writer, key, original, func(ctx context.Context, changed bool) (storage.RuntimeTask, error) {
			input := in
			if changed {
				input.Title, input.InputSHA256 = &later, digestCredential("changed-edit")
			}
			return peer.UpdateRuntimeTask(ctx, input)
		})
		now, err := peer.ReadRuntimeTask(ctx, access)
		if err != nil || original.Title != first || now.Title != later || now.Version != original.Version+1 {
			t.Fatalf("recovery did not preserve both revisions: %q, %q (%v)", original.Title, now.Title, err)
		}
		in.InputSHA256 = digestCredential("changed-edit")
		_, err = peer.UpdateRuntimeTask(ctx, in)
		assertClaimFault(t, err, "CONFLICT")
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("dependency edit keeps the later removal", func(t *testing.T) {
		ctx := t.Context()
		key, rows, worker := mongoWorkerWriteFixture(t, writer, "dependency")
		access := storage.TaskAccess{ProjectKey: key, TaskID: rows[0].ID, Credential: worker}
		before := mongoPlanControlCursor(t, peer, key)
		add := storage.RuntimeTaskDependencyEdit{RuntimeTaskEdit: mongoWriteEdit(access, rows[0].Version, "add-edge"),
			PrerequisiteID: rows[1].ID, Enabled: true}
		original := recoverMongoWorkerResult(t, writer, peer, "dependency edit", func(s *Store) (storage.RuntimeTask, error) {
			return s.EditRuntimeTaskDependency(ctx, add)
		}, func(saved storage.RuntimeTask) {
			remove := add
			remove.RuntimeTaskEdit = mongoWriteEdit(access, saved.Version, "remove-edge")
			remove.Enabled = false
			if _, err := peer.EditRuntimeTaskDependency(ctx, remove); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoTaskReceiptUnderProjectLock(t, writer, key, original, func(ctx context.Context, changed bool) (storage.RuntimeTask, error) {
			input := add
			if changed {
				input.ExpectedVersion++
				input.InputSHA256 = digestCredential("changed-edge")
			}
			return peer.EditRuntimeTaskDependency(ctx, input)
		})
		now, err := peer.ReadRuntimeTask(ctx, access)
		if err != nil || len(now.Dependencies) != 0 || len(original.Dependencies) != 1 || original.Dependencies[0].ID != rows[1].ID {
			t.Fatalf("recovery changed the dependency history: %d, %d (%v)", len(original.Dependencies), len(now.Dependencies), err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	t.Run("reorder keeps the latest queue position", func(t *testing.T) {
		ctx := t.Context()
		key, rows, worker := mongoWorkerWriteFixture(t, writer, "queue")
		access := storage.TaskAccess{ProjectKey: key, TaskID: rows[0].ID, Credential: worker}
		before := mongoPlanControlCursor(t, peer, key)
		move := storage.RuntimeTaskReorder{RuntimeTaskEdit: mongoWriteEdit(access, rows[0].Version, "move-after"),
			AnchorID: rows[1].ID, ExpectedAnchorVersion: rows[1].Version, Side: "after"}
		original := recoverMongoWorkerResult(t, writer, peer, "queue reorder", func(s *Store) (storage.RuntimeTask, error) {
			return s.ReorderRuntimeTask(ctx, move)
		}, func(saved storage.RuntimeTask) {
			anchor, err := peer.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: rows[1].ID, Credential: worker})
			if err != nil {
				t.Fatal(err)
			}
			undo := move
			undo.RuntimeTaskEdit = mongoWriteEdit(access, saved.Version, "move-before")
			undo.ExpectedAnchorVersion, undo.Side = anchor.Version, "before"
			if _, err := peer.ReorderRuntimeTask(ctx, undo); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoTaskReceiptUnderProjectLock(t, writer, key, original, func(ctx context.Context, changed bool) (storage.RuntimeTask, error) {
			input := move
			if changed {
				input.Side, input.InputSHA256 = "before", digestCredential("changed-reorder")
			}
			return peer.ReorderRuntimeTask(ctx, input)
		})
		queue, err := peer.ListRuntimeTasks(ctx, key, worker, "")
		if err != nil || len(queue) != 2 || queue[0].ID != rows[0].ID {
			t.Fatalf("recovery reordered the newer queue: %d tasks (%v)", len(queue), err)
		}
		assertMongoWorkerEventDelta(t, peer, key, before, 2)
	})
	verifyMongoLeasedWriteReceipts(t, writer, peer)
	t.Run("revocation denies the original response", func(t *testing.T) {
		ctx := t.Context()
		key, rows, worker := mongoWorkerWriteFixture(t, writer, "revocation")
		access := storage.TaskAccess{ProjectKey: key, TaskID: rows[0].ID, Credential: worker}
		title := "Committed before revocation"
		in := storage.RuntimeTaskUpdate{RuntimeTaskEdit: mongoWriteEdit(access, rows[0].Version, "revoked-edit"), Title: &title}
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			if err := peer.RevokeRuntimeAgent(ctx, key.Tenant, reconciliationOwner, "worker-revocation"); err != nil {
				t.Fatal(err)
			}
		})
		unknown, err := monitored.UpdateRuntimeTask(ctx, in)
		stop()
		assertClaimFault(t, err, "UNAUTHORIZED")
		now, readErr := peer.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: rows[0].ID, Credential: reconciliationOwner})
		if unknown.ID != "" || readErr != nil || now.Title != title {
			t.Fatalf("revocation leaked a receipt or lost the prior commit: %q (%v)", unknown.ID, readErr)
		}
	})
}

func verifyMongoLeasedWriteReceipts(t *testing.T, writer, peer *Store) {
	t.Helper()
	t.Run("note keeps the newer timeline", func(t *testing.T) {
		ctx := t.Context()
		lease := mongoWorkerWriteLease(t, writer, "note")
		before := mongoPlanControlCursor(t, peer, lease.ProjectKey)
		in := storage.RuntimeTaskNoteInput{ActiveTaskLease: lease, Kind: "progress", Body: "First note",
			RequestID: "first-note", InputSHA256: digestCredential("first-note")}
		original := recoverMongoWorkerResult(t, writer, peer, "progress note", func(s *Store) (storage.RuntimeTask, error) {
			return s.AddRuntimeTaskNote(ctx, in)
		}, func(_ storage.RuntimeTask) {
			next := in
			next.RequestID, next.InputSHA256, next.Body = "later-note", digestCredential("later-note"), "Later note"
			if _, err := peer.AddRuntimeTaskNote(ctx, next); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoTaskReceiptUnderProjectLock(t, writer, lease.ProjectKey, original, func(ctx context.Context, changed bool) (storage.RuntimeTask, error) {
			input := in
			if changed {
				input.Body, input.InputSHA256 = "Changed note", digestCredential("changed-note")
			}
			return peer.AddRuntimeTaskNote(ctx, input)
		})
		now, err := peer.ReadRuntimeTask(ctx, lease.TaskAccess)
		if err != nil || len(original.Notes) != 1 || original.Notes[0].Body != "First note" ||
			len(now.Notes) != 2 || now.Notes[1].Body != "Later note" {
			t.Fatalf("recovery changed the note timeline: %d, %d (%v)", len(original.Notes), len(now.Notes), err)
		}
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 2)
	})
	t.Run("checkpoint keeps the newer snapshot", func(t *testing.T) {
		ctx := t.Context()
		lease := mongoWorkerWriteLease(t, writer, "checkpoint")
		before := mongoPlanControlCursor(t, peer, lease.ProjectKey)
		in := storage.RuntimeTaskCheckpoint{ActiveTaskLease: lease, Snapshot: storage.TaskSnapshot{NextStep: "First snapshot"},
			RequestID: "first-snapshot", InputSHA256: digestCredential("first-snapshot")}
		original := recoverMongoWorkerResult(t, writer, peer, "checkpoint", func(s *Store) (storage.RuntimeTask, error) {
			return s.SaveRuntimeTaskCheckpoint(ctx, in)
		}, func(_ storage.RuntimeTask) {
			next := in
			next.RequestID, next.InputSHA256, next.Snapshot.NextStep = "later-snapshot", digestCredential("later-snapshot"), "Later snapshot"
			if _, err := peer.SaveRuntimeTaskCheckpoint(ctx, next); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoTaskReceiptUnderProjectLock(t, writer, lease.ProjectKey, original, func(ctx context.Context, changed bool) (storage.RuntimeTask, error) {
			input := in
			if changed {
				input.Snapshot.NextStep, input.InputSHA256 = "Changed checkpoint", digestCredential("changed-snapshot")
			}
			return peer.SaveRuntimeTaskCheckpoint(ctx, input)
		})
		now, err := peer.ReadRuntimeLatestCheckpoint(ctx, lease.TaskAccess)
		if err != nil || original.Checkpoint == nil || original.Checkpoint.Version != 1 ||
			now.Version != 2 || now.Snapshot.NextStep != "Later snapshot" {
			t.Fatalf("recovery changed checkpoint versions: current %d (%v)", now.Version, err)
		}
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 2)
	})
	t.Run("heartbeat keeps the newer presence", func(t *testing.T) {
		ctx := t.Context()
		lease := mongoWorkerWriteLease(t, writer, "heartbeat")
		before := mongoPlanControlCursor(t, peer, lease.ProjectKey)
		in := storage.RuntimeTaskHeartbeat{TaskHeartbeat: storage.TaskHeartbeat{ActiveTaskLease: lease, Model: "model-first", Progress: "First progress"},
			RequestID: "first-heartbeat", InputSHA256: digestCredential("first-heartbeat")}
		original := recoverMongoWorkerResult(t, writer, peer, "heartbeat", func(s *Store) (storage.RuntimeTask, error) {
			return s.HeartbeatRuntimeTask(ctx, in)
		}, func(_ storage.RuntimeTask) {
			next := in
			next.RequestID, next.InputSHA256 = "later-heartbeat", digestCredential("later-heartbeat")
			next.Model, next.Progress = "model-later", ""
			if _, err := peer.HeartbeatRuntimeTask(ctx, next); err != nil {
				t.Fatal(err)
			}
		})
		verifyMongoTaskReceiptUnderProjectLock(t, writer, lease.ProjectKey, original, func(ctx context.Context, changed bool) (storage.RuntimeTask, error) {
			input := in
			if changed {
				input.Model, input.InputSHA256 = "changed-model", digestCredential("changed-heartbeat")
			}
			return peer.HeartbeatRuntimeTask(ctx, input)
		})
		var identity struct{ Model string }
		err := peer.db.Collection(agentCollection).FindOne(ctx, bson.D{{Key: "_id", Value: agentID{Tenant: lease.Tenant, Actor: original.Holder}}}).Decode(&identity)
		if err != nil || identity.Model != "model-later" || len(original.Notes) != 1 || original.Notes[0].Body != "First progress" {
			t.Fatalf("recovery changed the later model or original progress: model=%q notes=%d (%v)", identity.Model, len(original.Notes), err)
		}
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 1)
	})
	t.Run("release keeps the successor lease", func(t *testing.T) {
		ctx := t.Context()
		lease := mongoWorkerWriteLease(t, writer, "release")
		before := mongoPlanControlCursor(t, peer, lease.ProjectKey)
		in := storage.RuntimeTaskRelease{ActiveTaskLease: lease, Reason: "Pause", RequestID: "release-once", InputSHA256: digestCredential("release-once")}
		original := recoverMongoWorkerResult(t, writer, peer, "release", func(s *Store) (storage.RuntimeTask, error) {
			return s.ReleaseRuntimeTask(ctx, in)
		}, func(_ storage.RuntimeTask) {
			claim, err := peer.Claim(ctx, storage.TaskClaimCommand{ProjectKey: lease.ProjectKey, TaskID: lease.TaskID, Credential: lease.Credential})
			if err != nil || claim == nil || claim.LeaseGeneration <= lease.LeaseGeneration {
				t.Fatalf("expected a successor lease: %v", err)
			}
		})
		verifyMongoTaskReceiptUnderProjectLock(t, writer, lease.ProjectKey, original, func(ctx context.Context, changed bool) (storage.RuntimeTask, error) {
			input := in
			if changed {
				input.Reason, input.InputSHA256 = "Changed release reason", digestCredential("changed-release")
			}
			return peer.ReleaseRuntimeTask(ctx, input)
		})
		now, err := peer.ReadRuntimeTask(ctx, lease.TaskAccess)
		if err != nil || original.Status != "todo" || now.Status != "doing" || now.Generation <= lease.LeaseGeneration {
			t.Fatalf("release recovery cleared the successor lease: %s, %s (%v)", original.Status, now.Status, err)
		}
		assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before, 2)
	})
}

func verifyMongoTaskReceiptUnderProjectLock(t *testing.T, writer *Store, key storage.ProjectKey, wanted storage.RuntimeTask,
	replay func(context.Context, bool) (storage.RuntimeTask, error),
) {
	t.Helper()
	defer lockMongoProjectMutation(t, writer, key)()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	got, err := replay(ctx, false)
	if err != nil || !reflect.DeepEqual(got, wanted) {
		t.Fatalf("original task receipt did not replay under project lock: %v", err)
	}
	_, err = replay(ctx, true)
	assertClaimFault(t, err, "CONFLICT")
}

func verifyMongoCheckpointBulkRollback(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	// given
	claim, _ := seedMongoProjectEventClaim(t, writer, "checkpoint-bulk-rollback")
	held, err := writer.Claim(ctx, claim)
	if err != nil || held == nil {
		t.Fatalf("could not claim the fixture task: %v", err)
	}
	lease := storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: claim.ProjectKey, TaskID: held.TaskID, Credential: claim.Credential},
		ClaimToken: held.Token, LeaseGeneration: held.LeaseGeneration}
	before, err := peer.SnapshotRuntimeProject(ctx, lease.ProjectKey, reconciliationOwner)
	if err != nil {
		t.Fatal(err)
	}
	request := storage.RuntimeTaskCheckpoint{ActiveTaskLease: lease, Snapshot: storage.TaskSnapshot{NextStep: "Continue after rollback"},
		RequestID: "checkpoint-after-rollback", InputSHA256: digestCredential("checkpoint-after-rollback")}
	task := taskID{Scope: keyForProject(lease.ProjectKey), Task: lease.TaskID}
	occupied := eventID{Scope: task.Scope, Cursor: before.Cursor + 1}
	events := writer.db.Collection(eventCollection)
	if _, err := events.InsertOne(ctx, eventDocument{ID: occupied, Value: storage.RuntimeProjectEvent{Cursor: occupied.Cursor, Kind: "fixture"}}); err != nil {
		t.Fatal(err)
	}

	// when
	result, err := writer.SaveRuntimeTaskCheckpoint(ctx, request)

	// then
	if err == nil || result.Checkpoint != nil {
		t.Fatal("an event collision allowed the checkpoint batch to commit")
	}
	after, err := peer.SnapshotRuntimeProject(ctx, lease.ProjectKey, reconciliationOwner)
	if err != nil || after.Cursor != before.Cursor || !reflect.DeepEqual(after.Tasks, before.Tasks) {
		t.Fatalf("checkpoint rollback changed the visible task or project cursor: %v", err)
	}
	history, err := peer.db.Collection(checkpointCollection).CountDocuments(ctx, bson.D{{Key: "_id", Value: checkpointID{Task: task, Version: 1}}})
	if err != nil || history != 0 {
		t.Fatalf("checkpoint rollback left %d history entries: %v", history, err)
	}
	if _, err := events.DeleteOne(ctx, bson.D{{Key: "_id", Value: occupied}}); err != nil {
		t.Fatal(err)
	}
	first, err := peer.SaveRuntimeTaskCheckpoint(ctx, request)
	if err != nil || first.Checkpoint == nil || first.Checkpoint.Version != 1 {
		t.Fatalf("the same request did not create exactly the first checkpoint: %v", err)
	}
	replay, err := writer.SaveRuntimeTaskCheckpoint(ctx, request)
	if err != nil || !reflect.DeepEqual(first.Checkpoint, replay.Checkpoint) {
		t.Fatalf("the original checkpoint receipt differed across connections: %v", err)
	}
	assertMongoWorkerEventDelta(t, peer, lease.ProjectKey, before.Cursor, 1)
}

func mongoWorkerWriteFixture(t *testing.T, store *Store, label string) (storage.ProjectKey, []storage.RuntimeTask, string) {
	t.Helper()
	ctx := t.Context()
	key := reconciliationProject(t, store, "write-receipt-"+label)
	credential := "synthetic-write-receipt-credential-" + label
	_, _, err := store.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, OwnerCredential: reconciliationOwner,
		ID: "worker-" + label, Name: "Receipt tester", Scope: "write", Credential: credential})
	if err != nil {
		t.Fatal(err)
	}
	in := reconciliationBatch(key, "seed", reconciliationOwner, "First task", "Second task")
	fingerprintReconciliationBatch(t, &in)
	rows, err := store.CreateRuntimeTasks(ctx, in)
	if err != nil || len(rows) != 2 {
		t.Fatalf("could not create the worker fixture: %d tasks (%v)", len(rows), err)
	}
	return key, rows, credential
}

func mongoWorkerWriteLease(t *testing.T, store *Store, label string) storage.ActiveTaskLease {
	t.Helper()
	key, rows, worker := mongoWorkerWriteFixture(t, store, label)
	claim, err := store.Claim(t.Context(), storage.TaskClaimCommand{ProjectKey: key, TaskID: rows[0].ID, Credential: worker})
	if err != nil || claim == nil {
		t.Fatalf("could not claim the fixture task: %v", err)
	}
	return storage.ActiveTaskLease{TaskAccess: storage.TaskAccess{ProjectKey: key, TaskID: rows[0].ID, Credential: worker},
		ClaimToken: claim.Token, LeaseGeneration: claim.LeaseGeneration}
}

func recoverMongoWorkerResult[T any](t *testing.T, writer, peer *Store, operation string, request func(*Store) (T, error), advance func(T)) T {
	t.Helper()
	var original T
	monitored, stop := losePlanControlCommitReply(t, writer, func() {
		var err error
		original, err = request(peer)
		if err != nil {
			t.Fatalf("peer could not read the committed %s receipt: %v", operation, err)
		}
		advance(original)
	})
	out, err := request(monitored)
	stop()
	if err != nil || !reflect.DeepEqual(out, original) {
		t.Fatalf("lost %s reply did not restore the original receipt: %v", operation, err)
	}
	return out
}

func mongoWriteEdit(access storage.TaskAccess, version int64, request string) storage.RuntimeTaskEdit {
	return storage.RuntimeTaskEdit{TaskAccess: access, ExpectedVersion: version, RequestID: request, InputSHA256: digestCredential(request)}
}

func assertMongoWorkerEventDelta(t *testing.T, peer *Store, key storage.ProjectKey, before, want int64) {
	t.Helper()
	if current := mongoPlanControlCursor(t, peer, key); current-before != want {
		t.Fatalf("expected %d new events, got %d", want, current-before)
	}
}
