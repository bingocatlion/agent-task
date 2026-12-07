// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/base64"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage/sqlite"
)

func TestSQLiteDocumentReceipt_ReplaysWhileFrozenPeerHoldsWriter(t *testing.T) {
	ctx := t.Context()
	writer, reader, loseReply, owner := openProjectEnrollmentReceiptFixture(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := reader.db.ExecContext(ctx, "PRAGMA busy_timeout=100")
	check(err)
	const project = "documents"
	_, err = writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	actor, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Editor", Scope: "write"})
	check(err)
	auth, err := reader.Authenticate(ctx, actor.Token, "")
	check(err)
	input := DocumentInput{DocumentRef: DocumentRef{DocumentScope: DocumentScope{Project: project}, Name: "guide"},
		Content: base64.StdEncoding.EncodeToString([]byte("Original document")), RequestID: "original-doc"}
	cancelled, cancel := context.WithCancel(ctx)
	defer cancel()
	if _, err := loseReply(cancel).PutDocument(cancelled, owner, input); PublicFault(err).Code != "COMMIT_UNKNOWN" {
		t.Fatalf("expected SQLite to lose the committed response: %v", err)
	}
	followup := input
	followup.RequestID = "followup-doc"
	followup.Content = base64.StdEncoding.EncodeToString([]byte("Later document"))
	latest, err := writer.PutDocument(ctx, auth, followup)
	check(err)
	check(writer.RevokeAgent(ctx, owner, auth.ID))

	schema := sqlite.NewSchema(writer.db, nil)
	freeze, err := schema.ChangeCutover(ctx, "freeze", "document-receipt-test", 1)
	check(err)
	before, err := reader.Events(ctx, owner, project, 0)
	check(err)
	lock, err := writer.db.BeginTx(ctx, nil)
	check(err)
	defer func() { _ = lock.Rollback() }()
	replay, err := reader.PutDocument(ctx, owner, input)
	if err != nil || replay.Version != 1 || replay.Name != latest.Name {
		t.Fatalf("expected original document receipt while peer holds the SQLite writer: %+v (%v)", replay, err)
	}
	changed := input
	changed.Content = followup.Content
	if _, err := reader.PutDocument(ctx, owner, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("changed content reused a prior request ID: %v", err)
	}
	if _, err := reader.PutDocument(ctx, auth, followup); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("revoked Agent could read an earlier write response: %v", err)
	}
	check(lock.Rollback())
	changed.RequestID = "new-frozen-doc"
	if _, err := reader.PutDocument(ctx, owner, changed); PublicFault(err).Code != "STORAGE_FROZEN" {
		t.Fatalf("a new request was not blocked by SQLite cutover: %v", err)
	}
	docs, err := reader.ListDocuments(ctx, owner, input.DocumentScope)
	check(err)
	if len(docs) != 1 || docs[0] != latest {
		t.Fatalf("receipt replay changed document state: %+v", docs)
	}
	after, err := reader.Events(ctx, owner, project, 0)
	check(err)
	state, err := schema.Cutover(ctx)
	check(err)
	if state.Phase != freeze.Phase || state.Epoch != freeze.Epoch || state.CutoverID != freeze.CutoverID ||
		len(before.Items) != len(after.Items) {
		t.Fatalf("receipt replay changed the cutover state or event log: %+v, %d → %d", state, len(before.Items), len(after.Items))
	}
}

func TestSQLiteTaskReceipt_ReplaysCommittedEditWhilePeerHoldsWriter(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "tasks.sqlite")
	open := func() *Store {
		t.Helper()
		store, err := Open(path, Options{})
		check(err)
		t.Cleanup(func() { check(store.Close()) })
		return store
	}
	writer, reader := open(), open()
	check(writer.Init(ctx))
	_, err := reader.db.ExecContext(ctx, "PRAGMA busy_timeout=100")
	check(err)
	owner := Actor{ID: "owner", Owner: true}
	const project = "demo"
	_, err = writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	task, err := writer.CreateTask(ctx, owner, CreateTaskInput{Project: project, RequestID: "seed-task", TaskDraft: TaskDraft{Title: "Original task"}})
	check(err)
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Editor", Scope: "write"})
	check(err)
	actor, err := reader.Authenticate(ctx, issued.Token, "")
	check(err)
	editedTitle := "Published task edit"
	input := UpdateTaskInput{TaskEditInput: TaskEditInput{
		Project: project, TaskID: task.ID, ExpectedVersion: task.Version, RequestID: "edit-reply-lost",
	}, Title: &editedTitle}

	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	faultDB := sql.OpenDB(&commitFaultConnector{dsn: dsn.String(), cancel: cancel, commitData: true})
	t.Cleanup(func() { check(faultDB.Close()) })
	interrupted := *writer
	interrupted.db = faultDB
	if _, err := interrupted.UpdateTask(canceled, actor, input); PublicFault(err).Code != "COMMIT_UNKNOWN" {
		t.Fatalf("expected the first edit to lose a committed reply: %v", err)
	}

	pending, err := writer.db.BeginTx(ctx, nil)
	check(err)
	defer func() { _ = pending.Rollback() }()
	_, err = pending.ExecContext(ctx, "UPDATE tasks SET title=?,version=version+1 WHERE project=? AND id=?", "Uncommitted follow-up", project, task.ID)
	check(err)
	readCtx, finish := context.WithTimeout(ctx, time.Second)
	defer finish()
	got, err := reader.UpdateTask(readCtx, actor, input)
	if err != nil || got.Title != editedTitle || got.Version != task.Version+1 {
		t.Fatalf("expected the original edit receipt while the writer is occupied: %+v, %v", got, err)
	}
	changedTitle := "Different input"
	input.Title = &changedTitle
	if _, err := reader.UpdateTask(readCtx, actor, input); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("changed input reused the same command receipt: %v", err)
	}
	check(pending.Rollback())

	check(writer.RevokeAgent(ctx, owner, actor.ID))
	input.Title = &editedTitle
	if _, err := reader.UpdateTask(ctx, actor, input); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("revoked editor replayed the receipt: %v", err)
	}
	page, err := reader.Events(ctx, owner, project, 0)
	check(err)
	updates := 0
	for _, event := range page.Items {
		if event.Kind == "task_updated" {
			updates++
		}
	}
	if updates != 1 {
		t.Fatalf("expected one published edit event, got %d", updates)
	}
}

func TestSQLiteTaskCheckpointViews_ReadCommittedHistoryWhilePeerWrites(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "checkpoints.sqlite")
	open := func() *Store {
		t.Helper()
		store, err := Open(path, Options{})
		check(err)
		t.Cleanup(func() { check(store.Close()) })
		return store
	}
	writer, reader := open(), open()
	check(writer.Init(ctx))
	_, err := reader.db.ExecContext(ctx, "PRAGMA busy_timeout=100")
	check(err)
	const project = "demo"
	owner := Actor{ID: "owner", Owner: true}
	_, err = writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	task, err := writer.CreateTask(ctx, owner, CreateTaskInput{Project: project, RequestID: "seed-checkpoint-task",
		TaskDraft: TaskDraft{Title: "Task with checkpoint history"}})
	check(err)
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Checkpoint reader", Scope: "read"})
	check(err)
	actor, err := reader.Authenticate(ctx, issued.Token, "")
	check(err)
	_, err = inTx(ctx, writer.db, func(tx *sql.Tx) (struct{}, error) {
		return struct{}{}, saveSnapshot(ctx, tx, task.ID, owner.ID, Snapshot{Branch: "main", NextStep: "Committed plan"}, writer.now().UnixMilli())
	})
	check(err)

	pending, err := writer.db.BeginTx(ctx, nil)
	check(err)
	defer func() { _ = pending.Rollback() }()
	check(saveSnapshot(ctx, pending, task.ID, owner.ID, Snapshot{Branch: "feature", NextStep: "Proposed plan"}, writer.now().UnixMilli()))
	readCtx, finish := context.WithTimeout(ctx, time.Second)
	defer finish()
	ref := taskInput{Project: project, TaskID: task.ID}
	latest, err := reader.latestTaskSnapshot(readCtx, actor, ref)
	if err != nil || latest.Version != 1 || latest.Snapshot.NextStep != "Committed plan" {
		t.Fatalf("expected committed checkpoint while the peer writes: %+v, %v", latest, err)
	}
	history, err := reader.listTaskSnapshots(readCtx, actor, taskSnapshotQuery{taskInput: ref, Limit: 1})
	if err != nil || len(history.Items) != 1 || history.Items[0].Branch != "main" || history.NextBeforeVersion != 0 {
		t.Fatalf("uncommitted checkpoint entered history: %+v, %v", history, err)
	}
	resume, err := reader.readMCPResumeContext(readCtx, actor, mcpSessionTarget{project: project, task: task.ID, target: "codex"})
	if err != nil || resume.Checkpoint == nil || resume.Checkpoint.Version != 1 || resume.Checkpoint.Snapshot.NextStep != "Committed plan" {
		t.Fatalf("MCP resume should use the committed checkpoint while the peer writes: %+v, %v", resume.Checkpoint, err)
	}

	check(pending.Commit())
	history, err = reader.listTaskSnapshots(ctx, actor, taskSnapshotQuery{taskInput: ref, Limit: 1})
	if err != nil || len(history.Items) != 1 || history.Items[0].Branch != "feature" || history.NextBeforeVersion != 2 {
		t.Fatalf("newly committed checkpoint did not enter paginated history: %+v, %v", history, err)
	}
	next, err := reader.listTaskSnapshots(ctx, actor, taskSnapshotQuery{taskInput: ref, Limit: 1, BeforeVersion: history.NextBeforeVersion})
	if err != nil || len(next.Items) != 1 || next.Items[0].Version != 1 || next.NextBeforeVersion != 0 {
		t.Fatalf("history skipped or duplicated the earlier version: %+v, %v", next, err)
	}
}
