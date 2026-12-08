// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestSQLiteManualDispatchResumeReadsWhilePeerWrites(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "resume.sqlite")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *Store {
		t.Helper()
		s, err := Open(path, Options{})
		check(err)
		t.Cleanup(func() { check(s.Close()) })
		return s
	}
	writer, peer := open(), open()
	check(writer.Init(ctx))
	_, err := peer.db.ExecContext(ctx, "PRAGMA busy_timeout=100")
	check(err)
	owner := Actor{ID: "owner", Owner: true}
	const project = "demo"
	_, err = writer.CreateProject(ctx, owner, Project{ID: project})
	check(err)
	_, err = writer.Import(ctx, owner, ImportInput{Project: project, Change: "release", Entries: []ImportEntry{
		{Key: "1.1", Title: "Validate Runner", Fingerprint: strings.Repeat("a", 64)},
	}})
	check(err)
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Runner Agent", Scope: "write"})
	check(err)
	actor, err := writer.Authenticate(ctx, issued.Token, "")
	check(err)
	binding, err := writer.PutDispatchBinding(ctx, owner, DispatchBinding{Project: project, BaseURL: "http://127.0.0.1:7412",
		PlatformProject: "workflows", WorkflowID: "build", RunnerID: "runner-one", Enabled: true})
	check(err)
	const request = "original-dispatch"
	reserved, err := writer.ReserveKeyedDispatch(ctx, actor, DispatchInput{ClaimInput: ClaimInput{Project: project},
		RequestID: request, BaseURL: binding.BaseURL, PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID})
	check(err)
	if reserved == nil || !reserved.KeyedCreation() {
		t.Fatalf("expected a keyed dispatch, got %+v", reserved)
	}
	lock, err := writer.db.BeginTx(ctx, nil)
	check(err)
	defer func() { _ = lock.Rollback() }()
	_, err = lock.ExecContext(ctx, "UPDATE dispatches SET status='unresolved' WHERE project=? AND request_id=?", project, request)
	check(err)
	readCtx, cancel := context.WithTimeout(ctx, time.Second)
	resumed, err := peer.ResumeManualDispatch(readCtx, actor, project, request)
	cancel()
	if err != nil || resumed.Key != reserved.Key || resumed.Status != "submitting" || resumed.Start || resumed.Attempt != reserved.Attempt {
		t.Fatalf("resume did not return the committed dispatch: %+v, %v", resumed, err)
	}
}

func TestRunnerOutbox_PreservesPendingKeyAndFencesStaleWorker_WhenUpgradingSQL21(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "upgrade.sqlite")
	now := time.Now()
	options := Options{Now: func() time.Time { return now }}
	open := func() *Store {
		t.Helper()
		s, err := Open(path, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		})
		return s
	}
	store := open()
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	before, err := store.applyMigrations(ctx, scripts[:21])
	if err != nil {
		t.Fatal(err)
	}
	const project = "test"
	const request = "old-request"
	const key = "d1_old"
	const platform = "https://platform.example"
	const agent = "old-agent"
	target, err := json.Marshal(DispatchBinding{Project: project, BaseURL: platform, WorkflowID: "build",
		PlatformProject: "remote-project", RunnerID: "local-runner"})
	if err != nil {
		t.Fatal(err)
	}
	seed := func(query string, args ...any) {
		t.Helper()
		if _, err := store.db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	seed(`INSERT INTO projects(id) VALUES(?)`, project)
	seed(`INSERT INTO agents(id,project,name,token_hash,expires) VALUES(?,?,?,?,?)`,
		agent, project, "Existing agent", hash("synthetic-agent-secret"), now.Add(time.Hour).UnixMilli())
	for i, status := range []string{"unresolved", "succeeded", "submitting"} {
		suffix := strconv.Itoa(i)
		task, id, dispatchKey := "task-"+suffix, request+"-"+suffix, key+"-"+suffix
		if i == 2 {
			dispatchKey = "d_legacy"
		}
		seed(`INSERT INTO tasks(id,project,change_key,spec_key,title,fingerprint,position,status,attempt,claimed_by,claim_token,lease_until)
			VALUES(?,?,'old-change',?,'Pending run','old-content',?,'doing',1,?,'synthetic-lease',?)`,
			task, project, suffix, i, agent, now.Add(runnerOutboxLease+time.Second).UnixMilli())
		seed(`INSERT INTO dispatches(project,request_id,fingerprint,task_id,attempt,agent_id,status,dispatch_key,target_snapshot)
			VALUES(?,?,'old-fingerprint',?,1,?,?,?,?)`, project, id, task, agent, status, dispatchKey, string(target))
	}

	upgraded, err := store.Migrate(ctx)
	if err != nil || upgraded.Version != len(scripts) || upgraded.History[20] != before.History[20] {
		t.Fatalf("expected an append-only migration: version=%d, err=%v", upgraded.Version, err)
	}
	peer := open()
	refs, err := peer.PendingRunnerDispatches(ctx, platform)
	if err != nil || len(refs) != 1 || refs[0].RequestID != request+"-0" {
		t.Fatalf("expected only the ongoing keyed dispatch after upgrade: %+v, %v", refs, err)
	}
	ref := refs[0]
	// Execute and selectively hide write commits on a third database connection.
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "_pragma=foreign_keys(1)&_txlock=immediate"}
	connector := &commitFaultConnector{dsn: dsn.String(), cancel: func() {}}
	faultDB := sql.OpenDB(connector)
	t.Cleanup(func() {
		if err := faultDB.Close(); err != nil {
			t.Error(err)
		}
	})
	broken := *peer
	broken.db = faultDB
	unknown, err := broken.ClaimRunnerDispatch(ctx, platform, ref)
	if PublicFault(err).Code != "COMMIT_UNKNOWN" || unknown.ClaimID != "" || unknown.CanAdvance {
		t.Fatalf("unconfirmed outbox claim returned a lease: %+v (%v)", unknown, err)
	}
	t.Run("cancelled claim reply leaves work available to the peer", func(t *testing.T) {
		claimCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		connector.commitData, connector.cancel = true, cancel
		unknown, err := broken.ClaimRunnerDispatch(claimCtx, platform, ref)
		if PublicFault(err).Code != "COMMIT_UNKNOWN" || unknown.ClaimID != "" || unknown.CanAdvance {
			t.Fatalf("cancelled claim returned executable work: %+v (%v)", unknown, err)
		}
		work, err := peer.ClaimRunnerDispatch(t.Context(), platform, ref)
		if err != nil || work.ClaimID == "" || !work.CanAdvance || work.Dispatch.Key != key+"-0" {
			t.Fatalf("peer could not take over the same dispatch before expiry: %+v (%v)", work, err)
		}
		if err := peer.ReleaseRunnerDispatch(t.Context(), ref, work.ClaimID); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("cancellation after snapshot start leaves work available to the peer", func(t *testing.T) {
		claimCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		connector.commitData, connector.cancel = true, func() { connector.onReadBegin = cancel }
		unknown, err := broken.ClaimRunnerDispatch(claimCtx, platform, ref)
		if claimCtx.Err() == nil {
			t.Fatal("the read transaction did not start after the lost commit reply")
		}
		if PublicFault(err).Code != "COMMIT_UNKNOWN" || unknown.ClaimID != "" || unknown.CanAdvance {
			t.Fatalf("cancelled readback returned executable work: %+v (%v)", unknown, err)
		}
		work, err := peer.ClaimRunnerDispatch(t.Context(), platform, ref)
		if err != nil || work.ClaimID == "" || !work.CanAdvance || work.Dispatch.Key != key+"-0" {
			t.Fatalf("peer could not take over after the SQLite snapshot was cancelled: %+v (%v)", work, err)
		}
		if err := peer.ReleaseRunnerDispatch(t.Context(), ref, work.ClaimID); err != nil {
			t.Fatal(err)
		}
	})
	connector.commitData, connector.cancel = true, func() {}
	first, err := broken.ClaimRunnerDispatch(ctx, platform, ref)
	if err != nil || first.ClaimID == "" || first.Dispatch.Key != key+"-0" {
		t.Fatalf("expected the original key in the first claim: %+v, %v", first.Dispatch, err)
	}
	if other, err := peer.ClaimRunnerDispatch(ctx, platform, ref); err != nil || other.ClaimID != "" {
		t.Fatalf("another Hub took active outbox lease: %q, %v", other.ClaimID, err)
	}
	now = now.Add(runnerOutboxLease)
	second, err := peer.ClaimRunnerDispatch(ctx, platform, ref)
	if err != nil || second.ClaimID == "" || second.ClaimID == first.ClaimID || second.Dispatch.Key != first.Dispatch.Key {
		t.Fatalf("peer could not reclaim the same dispatch after worker expiry: %+v, %v", second.Dispatch, err)
	}
	if err := store.ReleaseRunnerDispatch(ctx, ref, first.ClaimID); err != nil {
		t.Fatal(err)
	}
	connector.commitData, connector.cancel = false, func() {}
	if err := broken.ReleaseRunnerDispatch(ctx, ref, second.ClaimID); PublicFault(err).Code != "COMMIT_UNKNOWN" {
		t.Fatalf("release before commit should be unknown: %v", err)
	}
	var replacement RunnerDispatchWork
	connector.commitData, connector.cancel = true, func() {
		var claimErr error
		replacement, claimErr = store.ClaimRunnerDispatch(ctx, platform, ref)
		if claimErr != nil {
			t.Fatal(claimErr)
		}
	}
	if err := broken.ReleaseRunnerDispatch(ctx, ref, second.ClaimID); err != nil {
		t.Fatalf("could not confirm the original outbox release: %v", err)
	}
	if replacement.ClaimID == "" || replacement.ClaimID == second.ClaimID || replacement.Dispatch.Key != second.Dispatch.Key {
		t.Fatalf("the next worker did not inherit the released dispatch: %+v", replacement)
	}
	second = replacement
	t.Log("SQLite recovered a committed Runner outbox claim and confirmed release without replacing a peer's lease")
	now = now.Add(2 * time.Second) // The task lease has expired, but the second outbox claim is still current.
	observation := DispatchUpdate{RunID: "original-run", Status: "succeeded"}
	if _, err := store.ObserveRunnerDispatch(ctx, ref, first.ClaimID, observation); PublicFault(err).Code != "LEASE_LOST" {
		t.Fatalf("the expired worker mutated execution state: %v", err)
	}
	// Receipt rejection must roll back the event, terminal state and outbox.
	seed(`CREATE TRIGGER reject_runner_receipt BEFORE INSERT ON command_receipts
		WHEN NEW.kind='runner-terminal' BEGIN SELECT RAISE(ABORT, 'fixture rejected Runner receipt'); END`)
	if _, err := peer.ObserveRunnerDispatch(ctx, ref, second.ClaimID, observation); err == nil || !strings.Contains(err.Error(), "fixture rejected Runner receipt") {
		t.Fatalf("the Runner outcome did not fail with its receipt: %v", err)
	}
	seed(`DROP TRIGGER reject_runner_receipt`)
	connector.commitData, connector.cancel = false, func() {}
	if _, err := broken.ObserveRunnerDispatch(ctx, ref, second.ClaimID, observation); PublicFault(err).Code != "COMMIT_UNKNOWN" {
		t.Errorf("expected COMMIT_UNKNOWN before publication, got %v", err)
	}
	var staleEvents int
	if err := peer.db.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE kind='dispatch_stale_result'`).Scan(&staleEvents); err != nil || staleEvents != 0 {
		t.Fatalf("a failed receipt or commit published an event: %d, %v", staleEvents, err)
	}
	connector.commitData, connector.cancel = true, func() {}
	if completed, err := broken.ObserveRunnerDispatch(ctx, ref, second.ClaimID, observation); err != nil || completed.Status != "succeeded" || !completed.ReleasePending {
		t.Fatalf("the current worker could not close the dispatch: %+v, %v", completed, err)
	}
	if replay, err := store.ObserveRunnerDispatch(ctx, ref, second.ClaimID, observation); err != nil || replay.RunID != observation.RunID || replay.Status != observation.Status {
		t.Fatalf("peer did not recover the original outcome: %+v, %v", replay, err)
	}
	changed := observation
	changed.Result = "Another output for the same run"
	if _, err := store.ObserveRunnerDispatch(ctx, ref, second.ClaimID, changed); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("expected CONFLICT for changed terminal evidence, got %v", err)
	}
	var status string
	if err := peer.db.QueryRowContext(ctx, `SELECT status FROM tasks WHERE id=?`, first.Dispatch.TaskID).Scan(&status); err != nil || status != "doing" {
		t.Fatalf("late Runner result changed an expired task's status: %q, %v", status, err)
	}
	var remaining int
	if err := peer.db.QueryRowContext(ctx, `SELECT count(*) FROM runner_dispatch_outbox`).Scan(&remaining); err != nil || remaining != 0 {
		t.Fatalf("terminal dispatch left a pending outbox row: %d, %v", remaining, err)
	}
	if err := peer.db.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE kind='dispatch_stale_result'`).Scan(&staleEvents); err != nil || staleEvents != 1 {
		t.Fatalf("expected exactly one terminal event after replay: %d, %v", staleEvents, err)
	}
}
