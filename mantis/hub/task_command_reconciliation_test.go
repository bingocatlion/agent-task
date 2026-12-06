// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"
)

func TestSQLiteTaskCommandRecoversPublishedReceiptWithoutRepeatingTheWrite(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *Store {
		t.Helper()
		store, err := Open(path, Options{})
		check(err)
		t.Cleanup(func() { check(store.Close()) })
		return store
	}
	writer, peer := open(), open()
	check(writer.Init(ctx))
	const project = "receipt-project"
	owner := Actor{ID: "owner", Owner: true}
	_, err := writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	task, err := writer.CreateTask(ctx, owner, CreateTaskInput{Project: project, RequestID: "seed", TaskDraft: TaskDraft{Title: "Initial"}})
	check(err)
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Editor", Scope: "write"})
	check(err)
	actor, err := writer.Authenticate(ctx, issued.Token, "")
	check(err)
	firstTitle := "Original receipt"
	input := UpdateTaskInput{TaskEditInput: TaskEditInput{Project: project, TaskID: task.ID,
		RequestID: "reconcile-edit", ExpectedVersion: task.Version}, Title: &firstTitle}
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	connector := &commitFaultConnector{dsn: dsn.String(), cancel: func() {}}
	faultDB := sql.OpenDB(connector)
	t.Cleanup(func() { check(faultDB.Close()) })
	broken := *writer
	broken.db = faultDB

	unknown, err := broken.UpdateTask(ctx, actor, input)
	if PublicFault(err).Code != "COMMIT_UNKNOWN" || unknown.ID != "" {
		t.Fatalf("uncommitted edit produced a confirmation: %+v (%v)", unknown, err)
	}
	before, err := peer.GetTask(ctx, owner, project, task.ID)
	check(err)
	if before.Version != task.Version || before.Title != task.Title {
		t.Fatalf("uncommitted edit changed the task: %+v", before)
	}

	laterTitle := "Later committed edit"
	connector.commitData, connector.cancel = true, func() {
		later := input
		later.ExpectedVersion++
		later.RequestID, later.Title = "later-edit", &laterTitle
		_, err := peer.UpdateTask(ctx, actor, later)
		check(err)
	}
	original, err := broken.UpdateTask(ctx, actor, input)
	if err != nil || original.Title != firstTitle || original.Version != task.Version+1 {
		t.Fatalf("expected original confirmed edit after lost commit reply, version %d (%v)", original.Version, err)
	}
	current, err := peer.GetTask(ctx, owner, project, task.ID)
	check(err)
	if current.Title != laterTitle || current.Version != task.Version+2 {
		t.Fatalf("confirmation altered the later revision: %+v", current)
	}
	replayed, err := peer.UpdateTask(ctx, actor, input)
	if err != nil || replayed.Title != firstTitle || replayed.Version != original.Version {
		t.Fatalf("peer did not replay the original revision: %+v (%v)", replayed, err)
	}
	conflicting := input
	conflicting.Title = &laterTitle
	if _, err := peer.UpdateTask(ctx, actor, conflicting); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("same key accepted different parameters: %v", err)
	}

	input.RequestID, input.ExpectedVersion = "revoked-edit", current.Version
	connector.cancel = func() { check(peer.RevokeAgent(ctx, owner, actor.ID)) }
	denied, err := broken.UpdateTask(ctx, actor, input)
	if PublicFault(err).Code != "UNAUTHORIZED" || denied.ID != "" {
		t.Fatalf("revoked Agent received a confirmation: %+v (%v)", denied, err)
	}
	page, err := peer.Events(ctx, owner, project, 0)
	check(err)
	edits := 0
	for _, event := range page.Items {
		if event.Kind == "task_updated" {
			edits++
		}
	}
	if edits != 3 {
		t.Fatalf("expected only the three committed task updates, got %d", edits)
	}
	t.Log("Recovered the original SQLite receipt after a later edit and rejected recovery after Agent revocation")
}
