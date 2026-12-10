// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"database/sql"
	"net/url"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestSQLiteRunnerProgressReconcilesOnlyThePublishedObservation(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "runner.sqlite")
	now := time.Now().UTC().Truncate(time.Millisecond)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *Store {
		t.Helper()
		store, err := Open(path, Options{Now: func() time.Time { return now }})
		check(err)
		t.Cleanup(func() { check(store.Close()) })
		return store
	}
	writer, peer := open(), open()
	peer.db.SetMaxOpenConns(1)
	_, err := peer.db.ExecContext(ctx, "PRAGMA busy_timeout=100")
	check(err)
	scripts, err := loadMigrations()
	check(err)
	priorSchema, err := writer.applyMigrations(ctx, scripts[:56])
	check(err)
	const project = "runner-progress"
	owner := Actor{ID: "owner", Owner: true}
	_, err = writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	_, err = writer.CreateTasks(ctx, owner, CreateTasksInput{Project: project, RequestID: "prepare-task",
		Tasks: []BatchTaskDraft{{Ref: "runner", TaskDraft: TaskDraft{Title: "Track Runner progress"}}}})
	check(err)
	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Runner Agent", Scope: "write"})
	check(err)
	actor, err := writer.Authenticate(ctx, agent.Token, "")
	check(err)
	binding, err := writer.PutDispatchBinding(ctx, owner, DispatchBinding{Project: project, BaseURL: "http://127.0.0.1:7412",
		PlatformProject: "workflows", WorkflowID: "build", RunnerID: "runner-one", Enabled: true})
	check(err)
	ref := RunnerDispatchRef{Project: project, RequestID: "original-dispatch"}
	reserved, err := writer.ReserveKeyedDispatch(ctx, actor, DispatchInput{ClaimInput: ClaimInput{Project: project}, RequestID: ref.RequestID,
		BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID})
	check(err)
	if reserved == nil || !reserved.KeyedCreation() {
		t.Fatalf("fixture did not reserve a keyed dispatch: %+v", reserved)
	}
	updated, err := writer.Migrate(ctx)
	check(err)
	if !slices.Equal(updated.History[:56], priorSchema.History) || updated.Version != len(scripts) {
		t.Fatalf("upgrade changed the existing migration history: version %d", updated.Version)
	}
	work, err := writer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	check(err)
	if work.ClaimID == "" || !work.CanAdvance {
		t.Fatalf("fixture did not claim the original outbox: %+v", work)
	}
	allowed, err := writer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID)
	check(err)
	if !allowed {
		t.Fatal("the original outbox worker could not start its claimed reservation")
	}
	before, err := peer.GetTask(ctx, owner, project, reserved.TaskID)
	check(err)
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	connector := &commitFaultConnector{dsn: dsn.String()}
	faultDB := sql.OpenDB(connector)
	t.Cleanup(func() { check(faultDB.Close()) })
	broken := *writer
	broken.db = faultDB
	unresolved := DispatchUpdate{Status: "unresolved"}
	connector.cancel = func() {}
	unknown, err := broken.ObserveRunnerDispatch(ctx, ref, work.ClaimID, unresolved)
	if PublicFault(err).Code != "COMMIT_UNKNOWN" || unknown.TaskID != "" {
		t.Fatalf("the rejected progress commit returned an unconfirmed observation: %+v (%v)", unknown, err)
	}
	pending, err := peer.ResumeManualDispatch(ctx, actor, project, ref.RequestID)
	check(err)
	if pending.Status != "submitting" {
		t.Fatalf("rejected commit changed the dispatch: %s", pending.Status)
	}
	connector.commitData, connector.cancel = true, func() {}
	ready, err := broken.ObserveRunnerDispatch(ctx, ref, work.ClaimID, unresolved)
	if err != nil || ready.Status != unresolved.Status || ready.Key != reserved.Key {
		t.Fatalf("could not recover published unresolved Runner progress: %+v (%v)", ready, err)
	}

	now = now.Add(runnerOutboxLease)
	replacement, err := peer.ClaimRunnerDispatch(ctx, binding.BaseURL, ref)
	check(err)
	if replacement.ClaimID == "" || replacement.ClaimID == work.ClaimID || replacement.Dispatch.Key != reserved.Key {
		t.Fatalf("peer did not inherit the original pending dispatch: %+v", replacement)
	}
	allowed, err = writer.MayStartRunnerDispatch(ctx, binding.BaseURL, ref, work.ClaimID)
	check(err)
	if allowed {
		t.Fatal("an expired outbox worker could start a Runner")
	}
	_, err = writer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, DispatchUpdate{Status: "running", RunID: "stale-run"})
	if PublicFault(err).Code != "LEASE_LOST" {
		t.Fatalf("an expired worker could publish progress: %v", err)
	}
	work = replacement
	running := DispatchUpdate{Status: "running", RunID: "original-run"}
	connector.cancel = func() {}
	ready, err = broken.ObserveRunnerDispatch(ctx, ref, work.ClaimID, running)
	if err != nil || ready.Status != running.Status || ready.RunID != running.RunID || ready.Key != reserved.Key {
		t.Fatalf("could not recover published running Runner progress: %+v (%v)", ready, err)
	}
	after, err := peer.GetTask(ctx, owner, project, reserved.TaskID)
	check(err)
	if after.LeaseUntil == nil || before.LeaseUntil == nil || !after.LeaseUntil.After(*before.LeaseUntil) || after.Status != "doing" {
		t.Fatal("the original progress and task lease were not committed together")
	}
	connector.cancel = func() {
		latest, err := peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, running)
		check(err)
		if latest.Status != running.Status || latest.RunID != running.RunID {
			t.Fatalf("peer did not publish the later observation: %+v", latest)
		}
	}
	unknown, err = broken.ObserveRunnerDispatch(ctx, ref, work.ClaimID, running)
	if PublicFault(err).Code != "COMMIT_UNKNOWN" || unknown.TaskID != "" {
		t.Fatalf("later identical poll was mistaken for the original commit: %+v (%v)", unknown, err)
	}

	finished := DispatchUpdate{Status: "succeeded", RunID: running.RunID, Result: "Runner completed the fixture"}
	t.Run("a new terminal result requires the writer", func(t *testing.T) {
		lock, err := writer.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = lock.Rollback() }()
		result, err := peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, finished)
		if result.TaskID != "" || err == nil || !strings.Contains(err.Error(), "SQLITE_BUSY") {
			t.Fatalf("a new terminal result bypassed the SQLite writer: %+v (%v)", result, err)
		}
		task, err := peer.GetTask(ctx, owner, project, reserved.TaskID)
		if err != nil {
			t.Fatal(err)
		}
		if task.Status != "doing" || task.ClaimedBy != after.ClaimedBy || task.LeaseUntil == nil ||
			!task.LeaseUntil.Equal(*after.LeaseUntil) || len(task.Notes) != 0 {
			t.Fatalf("the blocked terminal result changed the task or its lease: %s, %d notes", task.Status, len(task.Notes))
		}
	})
	connector.cancel = func() {}
	settled, err := broken.ObserveRunnerDispatch(ctx, ref, work.ClaimID, finished)
	check(err)
	if settled.Status != "succeeded" || settled.ReleasePending {
		t.Fatalf("the current Runner could not settle its original task: %+v", settled)
	}
	changed := finished
	changed.Result = "Different evidence for the same run"
	changed.Project, changed.RequestID = ref.Project, ref.RequestID
	t.Run("a committed terminal result replays while the writer is held", func(t *testing.T) {
		lock, err := writer.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = lock.Rollback() }()
		replay, err := peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, finished)
		if err != nil || !reflect.DeepEqual(replay, settled) {
			t.Fatalf("the peer could not recover the published terminal response while the writer is held: %+v (%v)", replay, err)
		}
		result, err := peer.ObserveRunnerDispatch(ctx, ref, work.ClaimID, changed)
		if result.TaskID != "" || PublicFault(err).Code != "CONFLICT" {
			t.Fatalf("different evidence did not conflict while the writer is held: %+v (%v)", result, err)
		}
	})
	if _, err := peer.ApplyVerifiedDispatchResult(ctx, actor, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("verified terminal replay accepted different evidence: %v", err)
	}
	closed, err := peer.GetTask(ctx, owner, project, reserved.TaskID)
	check(err)
	if closed.Status != "review" || closed.LeaseUntil != nil || len(closed.Notes) != 1 || closed.Notes[0].Kind != "runner_result" {
		t.Fatalf("the committed terminal response did not produce exactly one review result: %s, %d notes", closed.Status, len(closed.Notes))
	}
	page, err := peer.Events(ctx, owner, project, 0)
	check(err)
	var unresolvedEvents, handoffs int
	for _, item := range page.Items {
		switch item.Kind {
		case "dispatch_unresolved":
			unresolvedEvents++
		case "task_handoff":
			handoffs++
		}
	}
	var present int
	check(peer.db.QueryRowContext(ctx, "SELECT count(*) FROM runner_dispatch_outbox WHERE project=? AND request_id=?", project, ref.RequestID).Scan(&present))
	if unresolvedEvents != 1 || handoffs != 1 || present != 0 {
		t.Fatalf("unexpected publication: unresolved events=%d handoffs=%d outbox=%d", unresolvedEvents, handoffs, present)
	}
	t.Log("SQLite recovered unresolved and running progress, renewed the original task and kept a superseded poll unknown")
}
