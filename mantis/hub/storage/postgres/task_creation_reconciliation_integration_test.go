// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
)

const taskCreationTenant = "task-creation-readback"
const taskCreationOwner = "postgres-fixture-task-creation-owner"

func verifyPostgresTaskCreationReadback(t *testing.T, writer, peer *Schema) {
	t.Helper()
	if err := writer.BootstrapRuntimeOwner(t.Context(), taskCreationTenant, taskCreationOwner); err != nil {
		t.Fatal(err)
	}
	t.Run("authorized project snapshot batches reads", func(t *testing.T) {
		verifyPostgresProjectSnapshotBatch(t, writer)
	})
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
		t.Run("committed batch replays under a project write lock", func(t *testing.T) {
			tx, err := writer.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, _, err := lockTaskProject(ctx, tx, key); err != nil {
				t.Fatal(err)
			}
			limited, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			replay, err := peer.CreateRuntimeTasks(limited, in)
			if err != nil || len(replay) != len(original) || replay[0].ID != original[0].ID ||
				replay[0].Title != original[0].Title || len(replay[0].Dependencies) != 1 || replay[0].Dependencies[0].ID != original[1].ID {
				t.Fatalf("project lock prevented the original batch receipt: %v", err)
			}
			_, err = peer.CreateRuntimeTasks(limited, next)
			assertPostgresReviewFault(t, err, "CONFLICT")
		})
		assertPostgresReadbackEvents(t, peer, key, "task_created", 2)
	})
	t.Run("concurrent three-task batches share one committed result", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
		defer cancel()
		key := postgresTaskCreationProject(t, writer, "batch-first-write")
		var priorDependencyVersion int64
		if err := peer.pool.QueryRow(ctx, `SELECT dependency_version FROM mantis.projects WHERE tenant_id=$1 AND id=$2`,
			key.Tenant, key.Project).Scan(&priorDependencyVersion); err != nil {
			t.Fatal(err)
		}
		in := postgresTaskCreationInput(t, key, taskCreationOwner, "batch-concurrent",
			storage.RuntimeTaskDraft{Ref: "work", Title: "Work", DependsRefs: []string{"prep"}},
			storage.RuntimeTaskDraft{Ref: "prep", Title: "Preparation"},
			storage.RuntimeTaskDraft{Ref: "review", Title: "Review", DependsRefs: []string{"work"}})
		if _, err := writer.pool.Exec(ctx, `CREATE FUNCTION mantis.hold_fixture_batch_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN PERFORM pg_advisory_xact_lock(22916731); RETURN NEW; END $$;
			CREATE TRIGGER fixture_hold_batch_receipt BEFORE INSERT ON mantis.command_receipts
			FOR EACH ROW WHEN (NEW.request_id='batch-concurrent') EXECUTE FUNCTION mantis.hold_fixture_batch_receipt()`); err != nil {
			t.Fatal(err)
		}
		tracer := &runtimeQueryCount{}
		config := writer.pool.Config()
		config.ConnConfig.Tracer = tracer
		pool, err := pgxpool.NewWithConfig(ctx, config)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		barrier, err := writer.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = barrier.Rollback(context.Background()) }()
		if _, err := barrier.Exec(ctx, "SELECT pg_advisory_xact_lock(22916731)"); err != nil {
			t.Fatal(err)
		}
		type response struct {
			tasks []storage.RuntimeTask
			err   error
		}
		first, second := make(chan response, 1), make(chan response, 1)
		go func() {
			tasks, err := writer.createRuntimeTasksOn(ctx, pool, in)
			first <- response{tasks, err}
		}()
		waitForPostgresLock(t, ctx, peer.pool, "INSERT INTO mantis.command_receipts%")
		go func() {
			tasks, err := peer.CreateRuntimeTasks(ctx, in)
			second <- response{tasks, err}
		}()
		waitForPostgresLock(t, ctx, peer.pool, "%SELECT deps_unblock_on FROM mantis.projects%")
		if err := barrier.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		created, replayed := <-first, <-second
		if created.err != nil || replayed.err != nil || len(created.tasks) != 3 || len(replayed.tasks) != 3 {
			t.Fatalf("concurrent batches failed to return their receipts: %v, %v", created.err, replayed.err)
		}
		for i, task := range created.tasks {
			if task.ID != replayed.tasks[i].ID || task.Title != in.Drafts[i].Title {
				t.Fatalf("task %d did not preserve the original ID and order", i)
			}
		}
		if work, review := replayed.tasks[0].Dependencies, replayed.tasks[2].Dependencies; len(work) != 1 ||
			work[0].ID != replayed.tasks[1].ID || len(review) != 1 || review[0].ID != replayed.tasks[0].ID {
			t.Fatal("batch replay lost its dependencies")
		}
		assertPostgresReadbackEvents(t, peer, key, "task_created", 3)
		page, err := peer.ReadRuntimeProjectEvents(ctx, key, taskCreationOwner, 0, true)
		if err != nil || len(page.Items) != len(created.tasks) || page.Next != 3 {
			t.Fatalf("the batch did not allocate three contiguous cursors: %v", err)
		}
		for i, event := range page.Items {
			if event.Cursor != int64(i+1) || event.TaskID != created.tasks[i].ID || event.Kind != "task_created" {
				t.Fatalf("cursor %d did not match the original task order", event.Cursor)
			}
		}
		var dependencyVersion int64
		if err := peer.pool.QueryRow(ctx, `SELECT dependency_version FROM mantis.projects WHERE tenant_id=$1 AND id=$2`,
			key.Tenant, key.Project).Scan(&dependencyVersion); err != nil || dependencyVersion != priorDependencyVersion+1 {
			t.Fatalf("the batch advanced the dependency version %d times: %v", dependencyVersion-priorDependencyVersion, err)
		}
		if operations := tracer.count.Load(); operations != 12 {
			t.Fatalf("fresh three-task batch used %d driver operations, expected 12 including begin and commit", operations)
		}
		t.Log("fresh three-task batch used 12 driver operations including begin and commit")
	})
	t.Run("a rejected middle insert rolls back every task, event and receipt", func(t *testing.T) {
		ctx := t.Context()
		key := postgresTaskCreationProject(t, writer, "batch-insert-rejected")
		const rejectedTitle = "Reject this fixture task"
		if _, err := writer.pool.Exec(ctx, `ALTER TABLE mantis.tasks ADD CONSTRAINT reject_fixture_middle_insert
			CHECK (project_id <> 'batch-insert-rejected' OR title <> 'Reject this fixture task')`); err != nil {
			t.Fatal(err)
		}
		before, err := peer.SnapshotRuntimeProject(ctx, key, taskCreationOwner)
		if err != nil {
			t.Fatal(err)
		}
		in := postgresTaskCreationInput(t, key, taskCreationOwner, "rollback-on-insert",
			storage.RuntimeTaskDraft{Ref: "one", Title: "First committed only as a batch"},
			storage.RuntimeTaskDraft{Ref: "two", Title: rejectedTitle},
			storage.RuntimeTaskDraft{Ref: "three", Title: "Last committed only as a batch"})
		result, err := writer.CreateRuntimeTasks(ctx, in)
		var rejected *pgconn.PgError
		if !errors.As(err, &rejected) || rejected.Code != "23514" || len(result) != 0 {
			t.Fatalf("middle task insert did not reject the batch: %v", err)
		}
		after, err := peer.SnapshotRuntimeProject(ctx, key, taskCreationOwner)
		if err != nil || len(after.Tasks) != 0 || after.Cursor != before.Cursor {
			t.Fatalf("a rejected batch published partial state: %v", err)
		}
		in = postgresTaskCreationInput(t, key, taskCreationOwner, in.RequestID, in.Drafts[0],
			storage.RuntimeTaskDraft{Ref: "two", Title: "Corrected task"}, in.Drafts[2])
		retried, err := peer.CreateRuntimeTasks(ctx, in)
		if err != nil || len(retried) != 3 {
			t.Fatalf("rejected batch reserved its request ID: %v", err)
		}
		assertPostgresReadbackEvents(t, peer, key, "task_created", 3)
	})
	t.Run("a rejected project event rolls back dependencies and cursor allocation", func(t *testing.T) {
		ctx := t.Context()
		key := postgresTaskCreationProject(t, writer, "batch-event-rejected")
		var priorDependencyVersion int64
		if err := peer.pool.QueryRow(ctx, `SELECT dependency_version FROM mantis.projects WHERE tenant_id=$1 AND id=$2`,
			key.Tenant, key.Project).Scan(&priorDependencyVersion); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.pool.Exec(ctx, `ALTER TABLE mantis.project_events ADD CONSTRAINT reject_fixture_batch_event
			CHECK (project_id <> 'batch-event-rejected' OR cursor <> 2)`); err != nil {
			t.Fatal(err)
		}
		in := postgresTaskCreationInput(t, key, taskCreationOwner, "rollback-on-event",
			storage.RuntimeTaskDraft{Ref: "prep", Title: "First task"},
			storage.RuntimeTaskDraft{Ref: "review", Title: "Second task", DependsRefs: []string{"prep"}})
		result, err := writer.CreateRuntimeTasks(ctx, in)
		var rejected *pgconn.PgError
		if !errors.As(err, &rejected) || rejected.Code != "23514" || len(result) != 0 {
			t.Fatalf("expected event insertion to reject the batch: %v", err)
		}
		var tasks, edges, receipts int
		var cursor, dependencyVersion int64
		if err := peer.pool.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2),
			(SELECT count(*) FROM mantis.task_dependencies WHERE tenant_id=$1 AND project_id=$2),
			(SELECT count(*) FROM mantis.command_receipts WHERE tenant_id=$1 AND project_id=$2),
			event_cursor,dependency_version FROM mantis.projects WHERE tenant_id=$1 AND id=$2`,
			key.Tenant, key.Project).Scan(&tasks, &edges, &receipts, &cursor, &dependencyVersion); err != nil ||
			tasks != 0 || edges != 0 || receipts != 0 || cursor != 0 || dependencyVersion != priorDependencyVersion {
			t.Fatalf("a rejected event left batch state: tasks=%d edges=%d receipts=%d cursor=%d dependency version=%d (%v)",
				tasks, edges, receipts, cursor, dependencyVersion, err)
		}
		if _, err := writer.pool.Exec(ctx, "ALTER TABLE mantis.project_events DROP CONSTRAINT reject_fixture_batch_event"); err != nil {
			t.Fatal(err)
		}
		retried, err := peer.CreateRuntimeTasks(ctx, in)
		if err != nil || len(retried) != 2 || len(retried[1].Dependencies) != 1 || retried[1].Dependencies[0].ID != retried[0].ID {
			t.Fatalf("retry did not commit the complete batch: %v", err)
		}
		assertPostgresReadbackEvents(t, peer, key, "task_created", 2)
	})
	t.Run("a rejected receipt returns no rolled back task IDs", func(t *testing.T) {
		ctx := t.Context()
		key := postgresTaskCreationProject(t, writer, "batch-receipt-rejected")
		in := postgresTaskCreationInput(t, key, taskCreationOwner, "fixture-rejected-batch-receipt",
			storage.RuntimeTaskDraft{Ref: "prep", Title: "First task"},
			storage.RuntimeTaskDraft{Ref: "review", Title: "Second task", DependsRefs: []string{"prep"}})
		before, err := peer.SnapshotRuntimeProject(ctx, key, taskCreationOwner)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writer.pool.Exec(ctx, `ALTER TABLE mantis.command_receipts ADD CONSTRAINT reject_fixture_batch_receipt
			CHECK (request_id <> 'fixture-rejected-batch-receipt')`); err != nil {
			t.Fatal(err)
		}
		out, err := writer.CreateRuntimeTasks(ctx, in)
		var rejected *pgconn.PgError
		if !errors.As(err, &rejected) || rejected.ConstraintName != "reject_fixture_batch_receipt" {
			t.Fatalf("expected the receipt insert to reject the batch: %v", err)
		}
		if len(out) != 0 {
			t.Errorf("receipt rejection returned %d rolled-back task IDs", len(out))
		}
		after, err := peer.SnapshotRuntimeProject(ctx, key, taskCreationOwner)
		if err != nil || len(after.Tasks) != 0 || after.Cursor != before.Cursor {
			t.Fatalf("rejected receipt left a visible task or event: %v", err)
		}
		if _, err := writer.pool.Exec(ctx, "ALTER TABLE mantis.command_receipts DROP CONSTRAINT reject_fixture_batch_receipt"); err != nil {
			t.Fatal(err)
		}
		first, err := peer.CreateRuntimeTasks(ctx, in)
		if err != nil || len(first) != 2 || len(first[1].Dependencies) != 1 || first[1].Dependencies[0].ID != first[0].ID {
			t.Fatalf("original request did not commit a complete batch on retry: %v", err)
		}
		again, err := writer.CreateRuntimeTasks(ctx, in)
		if err != nil || len(again) != len(first) || again[0].ID != first[0].ID || again[1].ID != first[1].ID {
			t.Fatalf("retry did not persist the original confirmed result: %v", err)
		}
		assertPostgresReadbackEvents(t, peer, key, "task_created", 2)
	})

	t.Run("the maximum batch preserves task order and deduplicates edges", func(t *testing.T) {
		ctx := t.Context()
		key := postgresTaskCreationProject(t, writer, "batch-maximum")
		drafts := make([]storage.RuntimeTaskDraft, storage.MaxTaskBatch)
		for i := range drafts {
			drafts[i] = storage.RuntimeTaskDraft{Ref: fmt.Sprintf("task-%d", i), Title: fmt.Sprintf("Task %d", i)}
			if i > 0 {
				previous := drafts[i-1].Ref
				drafts[i].DependsRefs = []string{previous, previous}
			}
		}
		in := postgresTaskCreationInput(t, key, taskCreationOwner, "batch-maximum", drafts...)
		if err := storage.ValidateRuntimeTaskBatch(in); err != nil {
			t.Fatal(err)
		}
		tasks, err := writer.CreateRuntimeTasks(ctx, in)
		if err != nil || len(tasks) != len(drafts) {
			t.Fatalf("could not write the maximum task batch: %v", err)
		}
		var events []string
		var cursor int64
		if err := peer.pool.QueryRow(ctx, `SELECT
			(SELECT array_agg(task_id ORDER BY cursor) FROM mantis.project_events WHERE tenant_id=$1 AND project_id=$2),
			event_cursor FROM mantis.projects WHERE tenant_id=$1 AND id=$2`,
			key.Tenant, key.Project).Scan(&events, &cursor); err != nil || len(events) != len(tasks) || cursor != int64(len(tasks)) {
			t.Fatalf("maximum batch events did not cover the entire cursor range: %v", err)
		}
		for i, task := range tasks {
			if task.ID != events[i] || task.Title != drafts[i].Title {
				t.Fatalf("maximum batch event %d did not match the task order", i+1)
			}
			if i > 0 && (len(task.Dependencies) != 1 || task.Dependencies[0].ID != tasks[i-1].ID) {
				t.Fatalf("maximum batch task %d did not keep one prerequisite", i+1)
			}
		}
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

func verifyPostgresProjectSnapshotBatch(t *testing.T, writer *Schema) {
	t.Helper()
	ctx := t.Context()
	key := postgresTaskCreationProject(t, writer, "snapshot-batch")
	in := postgresTaskCreationInput(t, key, taskCreationOwner, "snapshot-read",
		storage.RuntimeTaskDraft{Ref: "task", Title: "Ready for work", DependsRefs: []string{"before"}},
		storage.RuntimeTaskDraft{Ref: "before", Title: "Preparation"})
	created, err := writer.CreateRuntimeTasks(ctx, in)
	if err != nil || len(created) != 2 {
		t.Fatalf("seed task and prerequisite: %v", err)
	}
	const token = "postgres-fixture-snapshot-batch-reader"
	if _, _, err := writer.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{
		ProjectKey: key, OwnerCredential: taskCreationOwner, ID: "batch-viewer", Credential: token, Name: "Board reader", Scope: "read",
	}); err != nil {
		t.Fatal(err)
	}
	tracer := &runtimeQueryCount{}
	config := writer.pool.Config()
	config.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	reader := &Schema{pool: pool}
	tracer.count.Store(0)
	board, err := reader.SnapshotRuntimeProject(ctx, key, token)
	if err != nil || len(board.Tasks) != 2 || board.Cursor <= 0 || board.Tasks[0].ID != created[0].ID ||
		len(board.Tasks[0].Dependencies) != 1 || board.Tasks[0].Dependencies[0].ID != created[1].ID ||
		board.Tasks[0].Dependencies[0].Satisfied {
		t.Fatalf("snapshot lost the task, prerequisite or cursor: %v", err)
	}
	if operations := tracer.count.Load(); operations != 4 {
		t.Errorf("expected four driver operations including begin and commit, got %d", operations)
	}
	if err := writer.RevokeRuntimeAgent(ctx, key.Tenant, taskCreationOwner, "batch-viewer"); err != nil {
		t.Fatal(err)
	}
	board, err = reader.SnapshotRuntimeProject(ctx, key, token)
	assertPostgresReviewFault(t, err, "UNAUTHORIZED")
	if len(board.Tasks) != 0 || board.Cursor != 0 {
		t.Fatalf("revoked credential received snapshot data: %+v", board)
	}
}
