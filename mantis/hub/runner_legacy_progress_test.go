// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"database/sql"
	"net/url"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestDirectRunnerReconcilesOnlyItsPublishedProgress(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	now := time.Now().UTC().Truncate(time.Millisecond)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *Store {
		t.Helper()
		s, err := Open(path, Options{Now: func() time.Time { return now }})
		check(err)
		t.Cleanup(func() { check(s.Close()) })
		return s
	}
	writer, peer := open(), open()
	migrations, err := loadMigrations()
	check(err)
	prior, err := writer.applyMigrations(ctx, migrations[:58])
	check(err)
	const project = "direct-runner"
	owner := Actor{ID: "owner", Owner: true}
	_, err = writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	task, err := writer.CreateTask(ctx, owner, CreateTaskInput{Project: project, RequestID: "seed-task",
		TaskDraft: TaskDraft{Title: "Track direct Runner progress"}})
	check(err)
	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Direct Agent", Scope: "write"})
	check(err)
	worker, err := writer.Authenticate(ctx, agent.Token, "")
	check(err)
	binding, err := writer.PutDispatchBinding(ctx, owner, DispatchBinding{Project: project, BaseURL: "http://127.0.0.1:7412",
		PlatformProject: "workflows", WorkflowID: "build", RunnerID: "runner-one", Enabled: true})
	check(err)
	in := DispatchInput{ClaimInput: ClaimInput{Project: project}, RequestID: "direct-dispatch", TaskID: task.ID,
		BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID}
	reserved, err := writer.ReserveDispatch(ctx, worker, in)
	check(err)
	if reserved == nil || reserved.Status != "submitting" || reserved.KeyedCreation() {
		t.Fatal("expected a direct reservation with no managed outbox")
	}
	upgraded, err := writer.Migrate(ctx)
	check(err)
	if upgraded.Version != len(migrations) || len(upgraded.History) < 59 || !slices.Equal(upgraded.History[:58], prior.History) ||
		upgraded.History[58].Filename != "059_runner_direct_progress_observation.sql" {
		t.Fatalf("upgrade did not append the direct observation migration: schema %d", upgraded.Version)
	}
	ref := DispatchUpdate{Project: project, RequestID: in.RequestID, Status: "running", RunID: "first-run"}
	before, err := peer.GetTask(ctx, owner, project, task.ID)
	check(err)
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	connector := &commitFaultConnector{dsn: dsn.String(), cancel: func() {}}
	faultDB := sql.OpenDB(connector)
	t.Cleanup(func() { check(faultDB.Close()) })
	broken := *writer
	broken.db = faultDB

	now = now.Add(time.Minute)
	if out, err := broken.UpdateDispatch(ctx, worker, ref); PublicFault(err).Code != "COMMIT_UNKNOWN" || out.TaskID != "" {
		t.Fatalf("rolled-back update returned a confirmation: %+v (%v)", out, err)
	}
	after, err := peer.GetTask(ctx, owner, project, task.ID)
	check(err)
	if after.LeaseUntil == nil || before.LeaseUntil == nil || *after.LeaseUntil != *before.LeaseUntil {
		t.Fatal("rolled-back update renewed the task")
	}

	connector.commitData, connector.cancel = true, func() {}
	got, err := broken.UpdateDispatch(ctx, worker, ref)
	if err != nil || got.Status != ref.Status || got.RunID != ref.RunID || got.Key != reserved.Key || got.TaskID != task.ID {
		t.Fatalf("expected the committed direct Runner update after its lost reply: status=%s (%v)", got.Status, err)
	}
	first, err := peer.GetTask(ctx, owner, project, task.ID)
	check(err)
	if first.LeaseUntil == nil || first.LeaseUntil.Sub(*before.LeaseUntil) != time.Minute {
		t.Fatal("publishing progress did not renew the original lease")
	}
	_, err = peer.db.ExecContext(ctx, `CREATE TRIGGER reject_direct_progress BEFORE UPDATE OF direct_progress_observation_id ON dispatches
		WHEN NEW.direct_progress_observation_id IS NOT NULL
		BEGIN SELECT RAISE(ABORT, 'fixture rejects observation marker'); END;`)
	check(err)
	now = now.Add(time.Minute)
	if _, err := writer.UpdateDispatch(ctx, worker, ref); err == nil {
		t.Fatal("direct Runner accepted progress without its observation marker")
	}
	unchanged, err := peer.GetTask(ctx, owner, project, task.ID)
	check(err)
	if unchanged.LeaseUntil == nil || !unchanged.LeaseUntil.Equal(*first.LeaseUntil) {
		t.Fatal("failure to save the observation marker did not roll back the renewal")
	}
	_, err = peer.db.ExecContext(ctx, "DROP TRIGGER reject_direct_progress")
	check(err)

	connector.cancel = func() {
		now = now.Add(time.Minute)
		_, err := peer.UpdateDispatch(ctx, worker, ref)
		check(err)
	}
	if out, err := broken.UpdateDispatch(ctx, worker, ref); PublicFault(err).Code != "COMMIT_UNKNOWN" || out.TaskID != "" {
		t.Fatalf("another identical update was mistaken for the original commit: status=%s (%v)", out.Status, err)
	}
	latest, err := writer.GetTask(ctx, owner, project, task.ID)
	check(err)
	if latest.LeaseUntil == nil || latest.LeaseUntil.Sub(*first.LeaseUntil) != 2*time.Minute {
		t.Fatal("read-only reconciliation changed the peer lease")
	}

	pendingTask, err := writer.CreateTask(ctx, owner, CreateTaskInput{Project: project, RequestID: "seed-unresolved",
		TaskDraft: TaskDraft{Title: "Track an unresolved submission"}})
	check(err)
	in.TaskID, in.RequestID = pendingTask.ID, "unresolved-dispatch"
	_, err = writer.ReserveDispatch(ctx, worker, in)
	check(err)
	unresolved := DispatchUpdate{Project: project, RequestID: in.RequestID, Status: "unresolved", Result: "Runner response unavailable"}
	connector.cancel = func() {}
	settled, err := broken.UpdateDispatch(ctx, worker, unresolved)
	if err != nil || settled.Status != "unresolved" || settled.TaskID != pendingTask.ID {
		t.Fatalf("expected confirmation of the unresolved update: status=%s (%v)", settled.Status, err)
	}
	_, err = peer.UpdateDispatch(ctx, worker, unresolved)
	check(err)
	pending, err := peer.GetTask(ctx, owner, project, pendingTask.ID)
	check(err)
	if pending.Status != "blocked" || len(pending.Notes) != 1 {
		t.Fatalf("unresolved replay changed the blocked task evidence: status=%s notes=%d", pending.Status, len(pending.Notes))
	}

	now = now.Add(time.Minute)
	connector.cancel = func() { check(peer.RevokeAgent(ctx, owner, worker.ID)) }
	if got, err := broken.UpdateDispatch(ctx, worker, ref); PublicFault(err).Code != "UNAUTHORIZED" || got.TaskID != "" {
		t.Fatalf("revoked Agent read an unreturned progress response: status=%s (%v)", got.Status, err)
	}
	t.Log("Direct Runner recovered its published progress and retained uncertainty after an identical later renewal")
}
