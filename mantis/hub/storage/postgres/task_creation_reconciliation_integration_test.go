// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

const taskCreationTenant = "task-creation-readback"
const taskCreationOwner = "postgres-fixture-task-creation-owner"

func verifyPostgresTaskCreationReadback(t *testing.T, writer, peer *Schema) {
	t.Helper()
	if err := writer.BootstrapRuntimeOwner(t.Context(), taskCreationTenant, taskCreationOwner); err != nil {
		t.Fatal(err)
	}
	t.Run("board panels read the committed version during a project write", func(t *testing.T) {
		verifyPostgresBoardPanelsReadUnderWriter(t, writer, peer)
	})
	t.Run("project reads use one committed snapshot while a writer holds the cursor", func(t *testing.T) {
		ctx := t.Context()
		key := postgresTaskCreationProject(t, writer, "project-snapshot")
		in := postgresTaskCreationInput(t, key, taskCreationOwner, "snapshot-seed",
			storage.RuntimeTaskDraft{Ref: "task", Title: "First committed task", DependsRefs: []string{"before"}},
			storage.RuntimeTaskDraft{Ref: "before", Title: "Preparation"})
		tasks, err := writer.CreateRuntimeTasks(ctx, in)
		if err != nil || len(tasks) != 2 {
			t.Fatalf("create fixture tasks: %v", err)
		}
		const readerToken = "postgres-fixture-project-snapshot-reader"
		const readerID = "snapshot-reader"
		if _, _, err := writer.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{
			ProjectKey: key, OwnerCredential: taskCreationOwner, ID: readerID, Credential: readerToken,
			Name: "Snapshot reader", Scope: "read",
		}); err != nil {
			t.Fatal(err)
		}
		before, err := peer.SnapshotRuntimeProject(ctx, key, readerToken)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := writer.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		_, now, err := lockTaskProject(ctx, tx, key)
		if err != nil {
			t.Fatal(err)
		}
		const updated = "Title committed later"
		if _, err := tx.Exec(ctx, `UPDATE mantis.tasks SET title=$4,version=version+1
			WHERE tenant_id=$1 AND project_id=$2 AND id=$3`, key.Tenant, key.Project, tasks[0].ID, updated); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `UPDATE mantis.tasks SET status='done',version=version+1
			WHERE tenant_id=$1 AND project_id=$2 AND id=$3`, key.Tenant, key.Project, tasks[1].ID); err != nil {
			t.Fatal(err)
		}
		if _, err := appendTaskEvent(ctx, tx, key, tasks[0].ID, "owner", "task_updated", "todo", now); err != nil {
			t.Fatal(err)
		}
		deadline, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		old, err := peer.SnapshotRuntimeProject(deadline, key, readerToken)
		if err != nil || old.Cursor != before.Cursor || len(old.Tasks) != 2 || old.Tasks[0].Title != tasks[0].Title ||
			len(old.Tasks[0].Dependencies) != 1 || old.Tasks[0].Dependencies[0].Satisfied {
			t.Fatalf("snapshot waited for the writer or exposed an uncommitted revision: %v", err)
		}
		list, err := peer.ListRuntimeTasks(deadline, key, readerToken, "")
		if err != nil || len(list) != 2 || list[0].Title != tasks[0].Title {
			t.Fatalf("list waited for the writer or exposed an uncommitted task: %v", err)
		}
		page, err := peer.ReadRuntimeProjectEvents(deadline, key, readerToken, before.Cursor, true)
		if err != nil || len(page.Items) != 0 || page.Next != before.Cursor {
			t.Fatalf("event page waited for the writer or exposed the uncommitted cursor: %+v (%v)", page, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		current, err := peer.SnapshotRuntimeProject(ctx, key, readerToken)
		if err != nil || current.Cursor != before.Cursor+1 || len(current.Tasks) != 2 || current.Tasks[0].Title != updated ||
			len(current.Tasks[0].Dependencies) != 1 || !current.Tasks[0].Dependencies[0].Satisfied {
			t.Fatalf("committed snapshot did not advance task, dependency and cursor together: %v", err)
		}
		page, err = peer.ReadRuntimeProjectEvents(ctx, key, readerToken, before.Cursor, true)
		if err != nil || len(page.Items) != 1 || page.Items[0].TaskID != tasks[0].ID || page.Next != current.Cursor {
			t.Fatalf("event page did not advance with the committed snapshot: %+v (%v)", page, err)
		}
		if err := writer.RevokeRuntimeAgent(ctx, key.Tenant, taskCreationOwner, readerID); err != nil {
			t.Fatal(err)
		}
		_, err = peer.SnapshotRuntimeProject(ctx, key, readerToken)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
	})
	t.Run("batch recovers original order and dependencies after a peer edit", func(t *testing.T) {
		ctx := t.Context()
		key := postgresTaskCreationProject(t, writer, "batch")
		in := postgresTaskCreationInput(t, key, taskCreationOwner, "batch-first",
			storage.RuntimeTaskDraft{Ref: "write", Title: "Write the original checklist", DependsRefs: []string{"setup"}},
			storage.RuntimeTaskDraft{Ref: "setup", Title: "Prepare the workspace"})
		const updated = "Write the revised checklist"
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) ([]storage.RuntimeTask, error) {
			return s.createRuntimeTasksOn(ctx, pool, in)
		}, func(prior []storage.RuntimeTask) {
			if len(prior) != 2 || prior[0].ID == "" {
				t.Fatalf("peer did not find the committed batch: %+v", prior)
			}
			title := updated
			_, err := peer.UpdateRuntimeTask(ctx, storage.RuntimeTaskUpdate{RuntimeTaskEdit: storage.RuntimeTaskEdit{
				TaskAccess:      storage.TaskAccess{ProjectKey: key, TaskID: prior[0].ID, Credential: taskCreationOwner},
				ExpectedVersion: prior[0].Version,
			}, Title: &title})
			if err != nil {
				t.Fatal(err)
			}
		})
		if len(original) != 2 || original[0].Title != in.Drafts[0].Title || original[1].Title != in.Drafts[1].Title ||
			len(original[0].Dependencies) != 1 || original[0].Dependencies[0].ID != original[1].ID {
			t.Fatalf("the original batch lost its order or dependency IDs: %+v", original)
		}
		current, err := peer.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: key, TaskID: original[0].ID, Credential: taskCreationOwner})
		if err != nil || current.Title != updated || current.Version <= original[0].Version {
			t.Fatalf("readback reverted the peer edit: %+v, %v", current, err)
		}
		next := postgresTaskCreationInput(t, key, taskCreationOwner, in.RequestID,
			storage.RuntimeTaskDraft{Ref: "write", Title: "Different input", DependsRefs: []string{"setup"}}, in.Drafts[1])
		_, err = peer.CreateRuntimeTasks(ctx, next)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReadbackEvents(t, peer, key, "task_created", 2)
	})
	t.Run("single task recovers the original normalized receipt", func(t *testing.T) {
		ctx := t.Context()
		key := postgresTaskCreationProject(t, writer, "single")
		in := postgresTaskCreationInput(t, key, taskCreationOwner, "single-first",
			storage.RuntimeTaskDraft{Ref: "task", Title: "Single original task", Labels: []string{"release"}})
		original := recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) ([]storage.RuntimeTask, error) {
			return s.createRuntimeTasksOn(ctx, pool, in)
		}, func([]storage.RuntimeTask) {})
		if len(original) != 1 || original[0].ID == "" || original[0].Title != in.Drafts[0].Title {
			t.Fatalf("unexpected original single-task response: %+v", original)
		}

		changed := postgresTaskCreationInput(t, key, taskCreationOwner, in.RequestID,
			storage.RuntimeTaskDraft{Ref: "task", Title: "Different title", Labels: in.Drafts[0].Labels})
		_, err := peer.CreateRuntimeTasks(ctx, changed)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresReadbackEvents(t, peer, key, "task_created", 1)
	})
	t.Run("uncommitted batch waits for explicit retry", func(t *testing.T) {
		ctx := t.Context()
		key := postgresTaskCreationProject(t, writer, "rollback")
		in := postgresTaskCreationInput(t, key, taskCreationOwner, "retry-batch",
			storage.RuntimeTaskDraft{Ref: "first", Title: "First intended task"},
			storage.RuntimeTaskDraft{Ref: "second", Title: "Second intended task", DependsRefs: []string{"first"}})
		lost := runnerCommitLoss{transactionStarter: writer.pool}
		result, err := writer.createRuntimeTasksOn(ctx, lost, in)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if len(result) != 0 {
			t.Fatal("readback returned task IDs from an uncommitted batch")
		}
		snapshot, err := peer.SnapshotRuntimeProject(ctx, key, taskCreationOwner)
		if err != nil || len(snapshot.Tasks) != 0 {
			t.Fatalf("unconfirmed batch left durable tasks: %+v, %v", snapshot.Tasks, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "task_created", 0)
		result, err = peer.CreateRuntimeTasks(ctx, in)
		if err != nil || len(result) != 2 || len(result[1].Dependencies) != 1 || result[1].Dependencies[0].ID != result[0].ID {
			t.Fatalf("explicit retry did not create the intended batch: %+v, %v", result, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "task_created", 2)
	})
	t.Run("cancelled caller retries the committed task without duplicating it", func(t *testing.T) {
		key := postgresTaskCreationProject(t, writer, "cancelled")
		in := postgresTaskCreationInput(t, key, taskCreationOwner, "cancel-first",
			storage.RuntimeTaskDraft{Ref: "task", Title: "Task created before cancellation"})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: cancel}
		result, err := writer.createRuntimeTasksOn(ctx, lost, in)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if len(result) != 0 {
			t.Fatal("cancelled caller received an unconfirmed task ID")
		}
		snapshot, err := peer.SnapshotRuntimeProject(t.Context(), key, taskCreationOwner)
		if err != nil || len(snapshot.Tasks) != 1 {
			t.Fatalf("committed task was not visible to the peer: %+v, %v", snapshot.Tasks, err)
		}
		result, err = peer.CreateRuntimeTasks(t.Context(), in)
		if err != nil || len(result) != 1 || result[0].ID != snapshot.Tasks[0].ID {
			t.Fatalf("retry did not restore the one committed task: %+v, %v", result, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "task_created", 1)
	})
	t.Run("rotated credential cannot recover the old creation receipt", func(t *testing.T) {
		ctx := t.Context()
		key := postgresTaskCreationProject(t, writer, "rotated")
		const actor = "task-creator"
		const original = "postgres-fixture-task-creation-old"
		const replacement = "postgres-fixture-task-creation-new"
		if _, _, err := writer.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, ID: actor,
			Name: "Task creator", Scope: "write", OwnerCredential: taskCreationOwner, Credential: original}); err != nil {
			t.Fatal(err)
		}
		in := postgresTaskCreationInput(t, key, original, "rotate-first", storage.RuntimeTaskDraft{Ref: "task", Title: "Task created before rotation"})
		lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			change := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: actor, OwnerCredential: taskCreationOwner,
				NewCredential: replacement, Lifetime: time.Hour, RequestID: "rotate-task-creator"}
			if _, err := peer.RotateRuntimeAgent(ctx, change); err != nil {
				t.Fatal(err)
			}
		}}
		result, err := writer.createRuntimeTasksOn(ctx, lost, in)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		if len(result) != 0 {
			t.Fatal("readback disclosed the created task to a replaced credential")
		}
		snapshot, err := peer.SnapshotRuntimeProject(ctx, key, replacement)
		if err != nil || len(snapshot.Tasks) != 1 {
			t.Fatalf("active agent could not see the committed task: %+v, %v", snapshot.Tasks, err)
		}
		in.Credential = replacement
		result, err = peer.CreateRuntimeTasks(ctx, in)
		if err != nil || len(result) != 1 || result[0].ID != snapshot.Tasks[0].ID {
			t.Fatalf("active credential for the same actor did not restore the original task: %+v, %v", result, err)
		}
		assertPostgresReadbackEvents(t, peer, key, "task_created", 1)
	})
}

func postgresTaskCreationProject(t *testing.T, s *Schema, id string) storage.ProjectKey {
	t.Helper()
	key := storage.ProjectKey{Tenant: taskCreationTenant, Project: id}
	if _, err := s.CreateRuntimeProject(t.Context(), key, taskCreationOwner, "done"); err != nil {
		t.Fatal(err)
	}
	return key
}

func postgresTaskCreationInput(t *testing.T, key storage.ProjectKey, credential, request string, drafts ...storage.RuntimeTaskDraft) storage.RuntimeTaskBatch {
	t.Helper()
	in := storage.RuntimeTaskBatch{TaskAccess: storage.TaskAccess{ProjectKey: key, Credential: credential}, RequestID: request, Drafts: drafts}
	digest, err := in.CreationInputDigest()
	if err != nil {
		t.Fatal(err)
	}
	in.InputSHA256 = digest
	return in
}
