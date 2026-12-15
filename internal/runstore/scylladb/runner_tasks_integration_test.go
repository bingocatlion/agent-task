// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runnertaskstore"

	"github.com/gocql/gocql"
)

func testScyllaRunnerTasks(t *testing.T) (context.Context, *RunnerTasksRepo, *RunnerTasksRepo, *RunnersRepo) {
	t.Helper()
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	makeStores := func(session *gocql.Session) (*RunnerTasksRepo, *RunnersRepo) {
		t.Helper()
		accounts, err := OpenAccountsRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		projects, err := OpenProjectsRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		registry, err := OpenRunnersRepo(ctx, session, keyspace, accounts, projects)
		if err != nil {
			t.Fatal(err)
		}
		tasks, err := OpenRunnerTasksRepo(ctx, session, keyspace, registry)
		if err != nil {
			t.Fatal(err)
		}
		return tasks, registry
	}
	first, registry := makeStores(session)
	other, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(other.Close)
	second, _ := makeStores(other)
	for i, id := range []string{"scylla-task-runner-a", "scylla-task-runner-b"} {
		if err := registry.RegisterRunner(domain.Runner{ID: id, Name: id, OS: "linux", RunnerVersion: "99.0.0", NativeSandboxAvailable: true,
			Status: domain.RunnerStatusOnline, SessionTokenHash: strings.Repeat(string(rune('a'+i)), 64)}, false); err != nil {
			t.Fatal(err)
		}
	}
	return ctx, first, second, registry
}

func scriptTaskFixture(id, runner, run string, attempts int) domain.RunnerTask {
	return domain.RunnerTask{ID: id, RunnerID: runner, RunID: run, NodeID: "fixture-node", Provider: "terminal", Workspace: "runs/fixture/workspace",
		Command: "printf 'fixture'", MaxAttempts: attempts, Sandbox: &domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{ID: "native", Driver: domain.SandboxDriverNative}},
		Invocation: &domain.RunnerInvocation{RunID: run, NodeID: "fixture-node", InvocationID: id, ReportOutputs: true, OutputFiles: []string{"fixture.txt"}}}
}

func TestScyllaExecutionRunnerTasksExclusiveFIFOAndAttemptEvents(t *testing.T) {
	ctx, first, second, _ := testScyllaRunnerTasks(t)
	const runner = "scylla-task-runner-a"
	const run = "runner-fixture-parent"
	task := scriptTaskFixture("runner-fixture-oldest", runner, run, 2)
	task.CreatedAt = time.Now().Add(-time.Second)
	task.ProjectCredentialEnv = map[string]string{"EXAMPLE_SECRET": "synthetic-claim-only"}
	other := scriptTaskFixture("runner-fixture-newer", runner, run, 1)
	if err := first.PutRunnerTask(other); err != nil {
		t.Fatal(err)
	}
	if err := second.PutRunnerTask(task); err != nil {
		t.Fatal(err)
	}
	if err := first.PutRunnerTask(task); err != nil {
		t.Fatal(err)
	}
	changed := task
	changed.Command = "printf 'different'"
	if err := first.PutRunnerTask(changed); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("different script replaced an immutable task: %v", err)
	}
	unsafe := scriptTaskFixture("runner-fixture-secret", runner, run, 1)
	unsafe.Invocation.CodexAPIKey = "synthetic-never-stored"
	if err := first.PutRunnerTask(unsafe); !errors.Is(err, ErrRunnerTaskUnsupported) {
		t.Fatalf("unsupported provider credentials unexpectedly persisted: %v", err)
	}
	if ok, err := first.RunnerTaskAvailable("scylla-task-runner-b", []string{"terminal"}, true); err != nil || ok {
		t.Fatalf("another Runner could see pinned tasks: %t %v", ok, err)
	}
	claimed, ok, err := first.ClaimRunnerTask(runner, []string{"terminal"}, time.Now(), 5*time.Second, true)
	if err != nil || !ok || claimed.ID != task.ID || claimed.Attempt != 1 || claimed.Command != task.Command || claimed.ProjectCredentialEnv != nil {
		t.Fatalf("oldest claim or credential scrub differs: id=%s ok=%t %v", claimed.ID, ok, err)
	}
	if control, ok := second.RunnerTaskControl(task.ID); !ok || control.Command != "" || control.Invocation != nil || control.Attempt != 1 {
		t.Fatal("task control hydrated invocation or lost its fence")
	}
	if err := second.StartRunnerTask(task.ID, runner, 1, time.Now()); err != nil {
		t.Fatal(err)
	}
	appendEvents := func(attempt int, seqs ...int64) (int, error) {
		var events []domain.RunnerTaskEvent
		for _, seq := range seqs {
			events = append(events, domain.RunnerTaskEvent{Seq: seq, Type: "stdout", Data: "fixture event"})
		}
		return second.AppendLeasedRunnerTaskEvents(task.ID, runner, attempt, time.Now(), events)
	}
	if n, err := appendEvents(1, 3, 2, 2); n != 2 || err != nil {
		t.Fatalf("initial conditional event batch: %d %v", n, err)
	}
	if n, err := appendEvents(1, 1, 2); n != 1 || err != nil {
		t.Fatalf("late event and exact dedup: %d %v", n, err)
	}
	if events := first.RunnerTaskEventsAfter(task.ID, 3); len(events) != 1 || events[0].Seq != 4 {
		t.Fatalf("a delayed event was invisible behind the cursor: %+v", events)
	}
	var written int64
	query := `SELECT writetime(input_payload) FROM ` + first.authority + ` WHERE task_id = ? AND cursor = 0`
	if err := first.query(ctx, query, task.ID).Consistency(gocql.LocalSerial).Scan(&written); err != nil {
		t.Fatal(err)
	}
	if _, err := first.RenewRunnerTaskLease(task.ID, runner, 1, 125*time.Millisecond, time.Now()); err != nil {
		t.Fatal(err)
	}
	var after int64
	if err := first.query(ctx, query, task.ID).Consistency(gocql.LocalSerial).Scan(&after); err != nil || written != after {
		t.Fatalf("heartbeat rewrote the invocation blob: %v", err)
	}
	awaitScyllaTaskExpiry(t, ctx, second, task.ID)
	if recovered, err := second.ExpireRunnerTasks(time.Now()); err != nil || len(recovered) != 1 || recovered[0].ID != task.ID || recovered[0].Status != domain.RunnerTaskQueued {
		t.Fatalf("expired first attempt not returned to FIFO: %+v %v", recovered, err)
	}
	legacy, ok, err := first.ClaimRunnerTask(runner, []string{"terminal"}, time.Now(), 5*time.Second, false)
	if err != nil || !ok || legacy.ID != other.ID {
		t.Fatalf("legacy Runner was offered reclaimed task: id=%s ok=%t %v", legacy.ID, ok, err)
	}
	var wg sync.WaitGroup
	results := make(chan domain.RunnerTask, 2)
	for _, store := range []*RunnerTasksRepo{first, second} {
		wg.Go(func() {
			task, ok, err := store.ClaimRunnerTask(runner, []string{"terminal"}, time.Now(), 5*time.Second, true)
			if err != nil {
				t.Errorf("concurrent ScyllaDB claim: %v", err)
			}
			if ok {
				results <- task
			}
		})
	}
	wg.Wait()
	close(results)
	var claimedTasks []domain.RunnerTask
	for row := range results {
		claimedTasks = append(claimedTasks, row)
	}
	if len(claimedTasks) != 1 || claimedTasks[0].ID != task.ID || claimedTasks[0].Attempt != 2 {
		t.Fatalf("reclaimed task was not exclusive: %+v", claimedTasks)
	}
	if n, err := appendEvents(1, 6); n != 0 || !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("old attempt wrote events: %d %v", n, err)
	}
	if n, err := appendEvents(2, 1); n != 1 || err != nil {
		t.Fatalf("new attempt event: %d %v", n, err)
	}
	if err := first.CompleteRunnerTask(task.ID, runner, 1, domain.RunnerTaskSuccess, nil, "stale", "", nil, nil, time.Now()); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("old attempt overwrote terminal result: %v", err)
	}
	outputs := &domain.RunnerTaskOutputs{FileBlobs: map[string]domain.ArtifactBlob{"fixture.txt": {ID: "verified-output", Size: 7, SHA256: strings.Repeat("a", 64)}}}
	for range 2 {
		if err := first.CompleteRunnerTask(task.ID, runner, 2, domain.RunnerTaskSuccess, nil, "done", "", nil, outputs, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	if err := first.CompleteRunnerTask(task.ID, runner, 2, domain.RunnerTaskSuccess, nil, "different", "", nil, outputs, time.Now()); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("terminal evidence rewritten: %v", err)
	}
	finished, ok := second.RunnerTask(task.ID)
	if !ok || finished.Result != "done" || finished.Outputs == nil || finished.Outputs.FileBlobs["fixture.txt"].ID != "verified-output" ||
		finished.CompletedAt == nil || finished.LeaseUntil != nil || finished.Attempt != 2 {
		t.Fatal("terminal task receipt lost output identity or lease evidence")
	}
	if event := first.RunnerTaskEventsAfter(task.ID, 4); len(event) != 1 || event[0].Seq != domain.RunnerEventSequenceLimit+1 {
		t.Fatalf("global cursor did not advance across attempt: %+v", event)
	}
}

func awaitScyllaTaskExpiry(t *testing.T, ctx context.Context, store *RunnerTasksRepo, id string) {
	t.Helper()
	for {
		row, err := store.readTask(ctx, id, false)
		if err != nil {
			t.Fatal(err)
		}
		if row.lease <= row.now.UnixMilli() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("ScyllaDB task lease did not expire")
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestScyllaExecutionRunnerTasksCancelAndDeregisterFencesCandidates(t *testing.T) {
	ctx, first, second, registry := testScyllaRunnerTasks(t)
	const runner = "scylla-task-runner-a"
	for _, fixture := range []domain.RunnerTask{
		scriptTaskFixture("a-lease", runner, "cancel-scope", 1), scriptTaskFixture("b-queued", runner, "cancel-scope", 1),
		scriptTaskFixture("c-other", runner, "other-scope", 1),
	} {
		if err := first.PutRunnerTask(fixture); err != nil {
			t.Fatal(err)
		}
	}
	active, ok, err := first.ClaimRunnerTask(runner, []string{"terminal"}, time.Now(), 5*time.Second, true)
	if err != nil || !ok || active.ID != "a-lease" {
		t.Fatalf("claim before cancellation: %s %t %v", active.ID, ok, err)
	}
	ids, err := second.CancelRunnerTasksForRun("cancel-scope", time.Now())
	if err != nil || !slices.Equal(ids, []string{"a-lease", "b-queued"}) {
		t.Fatalf("by-run cancellation crossed authority: %v %v", ids, err)
	}
	if row, ok := first.RunnerTaskControl("b-queued"); !ok || row.Status != domain.RunnerTaskCanceled {
		t.Fatal("queued candidate not canceled")
	}
	if desired, err := first.RenewRunnerTaskLease(active.ID, runner, active.Attempt, 100*time.Millisecond, time.Now()); err != nil || desired != domain.RunnerTaskDesiredCancel {
		t.Fatalf("active lease did not receive cancellation: %q %v", desired, err)
	}
	if err := registry.DeregisterRunner(runner, time.Now()); err != nil {
		t.Fatal(err)
	}
	if row, ok := second.RunnerTaskControl("c-other"); !ok || row.Status != domain.RunnerTaskCanceled {
		t.Fatal("deregistration failed to cancel other still-queued work")
	}
	if _, ok, err := second.ClaimRunnerTask(runner, []string{"terminal"}, time.Now(), time.Second, true); err != nil || ok {
		t.Fatalf("revoked Runner still received work: %t %v", ok, err)
	}
	if err := second.PutRunnerTask(scriptTaskFixture("revoked-new", runner, "other-scope", 1)); !errors.Is(err, runnerstore.ErrNotFound) {
		t.Fatalf("new work targeted revoked Runner: %v", err)
	}
	awaitScyllaTaskExpiry(t, ctx, second, active.ID)
	if _, err := second.ExpireRunnerTasks(time.Now()); err != nil {
		t.Fatal(err)
	}
	if cleared, err := second.OutstandingDispatchRunnerWork("cancel-scope"); err != nil || !cleared {
		t.Fatalf("unacknowledged expired work lost its outstanding evidence: %t %v", cleared, err)
	}
	if row, ok := first.RunnerTask(active.ID); !ok || row.Status != domain.RunnerTaskFailed || row.Error != runnertaskstore.LeaseExpiredFailure {
		t.Fatal("revoked expired attempt was not durably failed")
	}
	if tasks := second.RunnerTasks(); len(tasks) != 3 {
		t.Fatalf("latest catalog lost terminal task records: %d", len(tasks))
	}
}

func TestScyllaExecutionRunnerTasksResumeHiddenStageAndPagePastStaleHints(t *testing.T) {
	ctx, first, second, _ := testScyllaRunnerTasks(t)
	const runner = "scylla-task-runner-a"
	task := scriptTaskFixture("staged-runner-task", runner, "stage-run", 1)
	payload, err := encodeTaskInput(task)
	if err != nil {
		t.Fatal(err)
	}
	created := time.Now().UnixMilli()
	nonce, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	row := scyllaTaskRow{id: task.ID, runner: runner, run: task.RunID, node: task.NodeID, provider: task.Provider,
		status: taskPreparing, maxAttempts: 1, created: created, updated: created, version: 1, operation: nonce, input: payload}
	if staged, err := first.stageTask(ctx, row); err != nil || !staged {
		t.Fatalf("prepare authoritative task: %t %v", staged, err)
	}
	insert := `INSERT INTO ` + first.queue + ` (runner_id, created_ms, task_id) VALUES (?, ?, ?)`
	if err := first.query(ctx, insert, runner, created, task.ID).Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	if _, exists := second.RunnerTask(task.ID); exists {
		t.Fatal("staged task became visible before candidate publication")
	}
	if ok, err := second.RunnerTaskAvailable(runner, []string{"terminal"}, true); err != nil || ok {
		t.Fatalf("queue hint authorized staged task: %t %v", ok, err)
	}
	for index := range 65 {
		if err := first.query(ctx, insert, runner, created-1, fmt.Sprintf("stale-candidate-%03d", index)).Consistency(gocql.LocalQuorum).Exec(); err != nil {
			t.Fatal(err)
		}
	}
	if err := second.PutRunnerTask(task); err != nil {
		t.Fatal(err)
	}
	claimed, ok, err := first.ClaimRunnerTask(runner, []string{"terminal"}, time.Now(), 10*time.Second, true)
	if err != nil || !ok || claimed.ID != task.ID || claimed.Attempt != 1 || claimed.CreatedAt.UnixMilli() != created {
		t.Fatalf("resumed task behind an entire stale page was not claimable: %s %t %v", claimed.ID, ok, err)
	}
	if outstanding, err := second.OutstandingDispatchRunnerWork(task.RunID); err != nil || !outstanding {
		t.Fatalf("resumed stage did not publish its by-run candidate: %t %v", outstanding, err)
	}
}
