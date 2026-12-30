// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoRunnerTaskEmptyClaimSkipsFenceAndPositiveProbeRechecksRevocation(t *testing.T) {
	var probes, fences, commits atomic.Int32
	var pause atomic.Bool
	atFence, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, cmd *event.CommandStartedEvent) {
		switch {
		case cmd.CommandName == "find" && cmd.Command.Lookup("find").StringValue() == runnerTasks:
			concern, _ := cmd.Command.Lookup("readConcern").DocumentOK()
			if level, _ := concern.Lookup("level").StringValueOK(); level == "majority" {
				probes.Add(1)
			}
		case cmd.CommandName == "findAndModify" && cmd.Command.Lookup("findAndModify").StringValue() == runnerRegistryEntries:
			fences.Add(1)
			if pause.CompareAndSwap(true, false) {
				close(atFence)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}
		case cmd.CommandName == "commitTransaction":
			commits.Add(1)
		}
	}}
	ctx, store, db := newMongoRunnerTaskFixture(t, monitor)
	peer, err := OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	const runnerID, taskID = "claim-probe-runner", "claim-probe-unbound"
	const owner int64 = 73
	runner := registerMongoTeamRunner(t, store, runnerID, owner, domain.RunnerVersionArtifactTransfer)
	now := time.Now().UTC()
	mustPutMongoRunnerTask(t, store, domain.RunnerTask{ID: "claim-probe-other-provider", Provider: "claude-code"})
	beforeProbe, beforeFence, beforeCommit := probes.Load(), fences.Load(), commits.Load()
	if task, found, err := store.ClaimRunnerTask(runnerID, []string{"codex"}, now, time.Minute, true); err != nil || found || task.ID != "" {
		t.Fatalf("empty eligible queue: task=%q found=%t err=%v", task.ID, found, err)
	}
	if probes.Load() != beforeProbe+1 || fences.Load() != beforeFence || commits.Load() != beforeCommit {
		t.Fatal("empty claim must perform one majority read and skip the Runner fence and commit")
	}

	mustPutMongoRunnerTask(t, store, domain.RunnerTask{ID: taskID, Provider: "codex"})
	beforeProbe = probes.Load()
	type result struct {
		task  domain.RunnerTask
		found bool
		err   error
	}
	done := make(chan result, 1)
	pause.Store(true)
	go func() {
		task, found, err := store.ClaimRunnerTask(runnerID, []string{"codex"}, now, time.Minute, true)
		done <- result{task: task, found: found, err: err}
	}()
	waitForFixedDispatchResult(t, atFence)
	if probes.Load() != beforeProbe+1 {
		t.Fatal("claim did not reach the Runner fence after its positive probe")
	}
	if err := peer.DeregisterRunner(runnerID, now); err != nil {
		t.Fatal(err)
	}
	if _, found := peer.RunnerSessionByHash(runner.SessionTokenHash); found {
		t.Fatal("Runner session remained valid after revocation")
	}
	release()
	if outcome := waitForFixedDispatchResult(t, done); outcome.err != nil || outcome.found || outcome.task.ID != "" {
		t.Fatalf("positive advisory read let revoked Runner claim: %+v", outcome)
	}
	if task, found := peer.RunnerTaskControl(taskID); !found || task.Status != domain.RunnerTaskQueued || task.Attempt != 0 {
		t.Fatalf("revoked claim changed the queued task: status=%q attempt=%d found=%t", task.Status, task.Attempt, found)
	}
	mustClaimMongoRunnerTask(t, peer, "claim-probe-other-runner", "codex", taskID, now)
}

func TestMongoRunnerTaskClaimsAreExclusiveAndFIFO(t *testing.T) {
	ctx, store, db := newMongoRunnerTaskFixture(t, nil)
	peer, err := OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	// Insert in reverse age order so an insertion-order scan cannot pass.
	tasks := []domain.RunnerTask{
		{ID: "eligible-newest", Provider: "codex", CreatedAt: now.Add(-time.Second)},
		{ID: "eligible-second", Provider: "codex", CreatedAt: now.Add(-2 * time.Second)},
		{ID: "eligible-oldest", Provider: "codex", CreatedAt: now.Add(-3 * time.Second)},
		{ID: "different-provider", Provider: "claude-code", CreatedAt: now.Add(-4 * time.Second)},
		{ID: "pinned-older", RunnerID: "pinned-runner", Provider: "codex", CreatedAt: now.Add(-5 * time.Second)},
	}
	for _, task := range tasks {
		mustPutMongoRunnerTask(t, store, task)
	}
	if available, err := store.RunnerTaskAvailable("runner-a", []string{" ", "codex "}, true); err != nil || !available {
		t.Fatalf("compatible queue is unavailable: %v %v", available, err)
	}
	if available, err := store.RunnerTaskAvailable("runner-a", []string{" ", "missing"}, true); err != nil || available {
		t.Fatalf("incompatible queue availability: %v %v", available, err)
	}

	type outcome struct {
		runner string
		task   domain.RunnerTask
		found  bool
		err    error
	}
	start := make(chan struct{})
	results := make(chan outcome, 2)
	for _, worker := range []struct {
		id    string
		store runnertaskstore.Store
	}{{"runner-a", store}, {"runner-b", peer}} {
		go func() {
			<-start
			task, found, err := worker.store.ClaimRunnerTask(worker.id, []string{" codex "}, now, time.Minute, true)
			results <- outcome{worker.id, task, found, err}
		}()
	}
	close(start)
	want := map[string]bool{"eligible-oldest": true, "eligible-second": true}
	for range 2 {
		select {
		case result := <-results:
			if result.err != nil || !result.found || !want[result.task.ID] ||
				result.task.Status != domain.RunnerTaskLeased || result.task.Attempt != 1 ||
				!result.task.HasLiveLease(result.runner, 1, now) {
				t.Fatalf("invalid concurrent FIFO claim: runner=%q task=%q found=%v error=%v", result.runner, result.task.ID, result.found, result.err)
			}
			if result.task.LeaseUntil == nil || !result.task.LeaseUntil.Equal(now.Add(time.Minute)) {
				t.Fatal("lease deadline does not match the requested duration")
			}
			delete(want, result.task.ID)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if len(want) != 0 {
		t.Fatalf("oldest eligible tasks were skipped: %v", want)
	}
	mustClaimMongoRunnerTask(t, store, "runner-a", "codex", "eligible-newest", now)
	if available, err := store.RunnerTaskAvailable("runner-a", []string{"codex"}, true); err != nil || available {
		t.Fatalf("another runner's pinned task leaked into availability: %v %v", available, err)
	}
	if task, found, err := store.ClaimRunnerTask("runner-a", []string{"codex"}, now, time.Minute, true); err != nil || found {
		t.Fatalf("another runner's pinned task was eligible: task=%q found=%v error=%v", task.ID, found, err)
	}
	mustClaimMongoRunnerTask(t, store, "pinned-runner", "codex", "pinned-older", now)
	mustClaimMongoRunnerTask(t, store, "runner-b", "claude-code", "different-provider", now)
}

func TestMongoRunnerTaskLeasesFenceAttemptsAndPreserveEventCursor(t *testing.T) {
	ctx, store, db := newMongoRunnerTaskFixture(t, nil)
	runs, err := OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	// A legacy unbound run can hand a task to another Runner after expiry.
	// Keyed fixed-target runs keep their admitted machine for every attempt.
	run := fixtureRun("execution", "runner-observed-run")
	run.ExecutionContext.ExecutionRunnerID, run.ExecutionContext.ExecutionMode = "", ""
	run.ExecutionContext.ExecutionPinned = false
	run.OwnerInstanceID, run.Generation, run.LeaseUntil = "", 0, time.Time{}
	if err := runs.insertRun(ctx, run, ""); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	task := domain.RunnerTask{
		ID: "observed-runner-task", Provider: "codex", RunID: run.ID, NodeID: "build",
		Prompt: "Build and write a report", MaxAttempts: 2, CreatedAt: now,
		Invocation: mongoRunnerInvocation(run.ID),
	}
	mustPutMongoRunnerTask(t, store, task)
	mustSeeOutstandingMongoRunnerWork(t, store, run.ID, true)
	first := mustClaimMongoRunnerTask(t, store, "first-runner", "codex", task.ID, now)
	started := now.Add(time.Second)
	if err := store.StartRunnerTask(first.ID, "first-runner", first.Attempt, started); err != nil {
		t.Fatal(err)
	}
	original := []domain.RunnerTaskEvent{{Seq: 1, Type: "stdout", Data: "first attempt", Ts: started}}
	mustAppendMongoRunnerEvents(t, store, first.ID, "first-runner", first.Attempt, started, original, 1)
	replay := []domain.RunnerTaskEvent{
		{Seq: 1, Type: "stdout", Data: "duplicate cannot overwrite", Ts: started},
		{Seq: 3, Type: "stdout", Data: "new first-attempt line", Ts: started},
	}
	mustAppendMongoRunnerEvents(t, store, first.ID, "first-runner", first.Attempt, started, replay, 1)
	late := []domain.RunnerTaskEvent{{Seq: 2, Type: "stderr", Data: "late first-attempt warning", Ts: started}}
	mustAppendMongoRunnerEvents(t, store, first.ID, "first-runner", first.Attempt, started, late, 1)
	mustAppendMongoRunnerEvents(t, store, first.ID, "first-runner", first.Attempt, started, late, 0)
	afterThird := store.RunnerTaskEventsAfter(first.ID, 3)
	if len(afterThird) != 1 || afterThird[0].Data != late[0].Data || afterThird[0].Seq <= 3 {
		t.Fatal("late first-attempt event was hidden from an existing cursor")
	}
	firstCursor := afterThird[0].Seq
	mustRejectMongoRunnerWrites(t, store, first.ID, "other-runner", first.Attempt, started)
	mustRejectMongoRunnerWrites(t, store, first.ID, "first-runner", 0, started)
	mustRejectMongoRunnerWrites(t, store, first.ID, "first-runner", first.Attempt, now.Add(time.Minute))

	afterExpiry := now.Add(time.Minute + time.Second)
	expired, err := store.ExpireRunnerTasks(afterExpiry)
	if err != nil || len(expired) != 1 || expired[0].Status != domain.RunnerTaskQueued || expired[0].Attempt != 1 ||
		expired[0].Invocation == nil || expired[0].Invocation.CodexAPIKey != task.Invocation.CodexAPIKey {
		t.Fatalf("expiry did not requeue attempt one with its invocation: recovered=%d error=%v", len(expired), err)
	}
	mustSeeOutstandingMongoRunnerWork(t, store, run.ID, true)
	if exists, err := store.RunnerTaskAvailable("legacy-runner", []string{"codex"}, false); err != nil || exists {
		t.Fatalf("legacy runner can see a reclaimed task: %v %v", exists, err)
	}
	if claimed, ok, err := store.ClaimRunnerTask("legacy-runner", []string{"codex"}, afterExpiry, time.Minute, false); err != nil || ok {
		t.Fatalf("legacy runner claimed a reclaimed task: id=%q found=%v error=%v", claimed.ID, ok, err)
	}
	second := mustClaimMongoRunnerTask(t, store, "second-runner", "codex", task.ID, afterExpiry)
	if second.Attempt != 2 {
		t.Fatalf("reclaimed attempt=%d, want 2", second.Attempt)
	}
	mustRejectMongoRunnerWrites(t, store, second.ID, "first-runner", second.Attempt, afterExpiry)
	mustRejectMongoRunnerWrites(t, store, second.ID, "second-runner", first.Attempt, afterExpiry)
	mustAppendMongoRunnerEvents(t, store, second.ID, "second-runner", second.Attempt, afterExpiry,
		[]domain.RunnerTaskEvent{{Seq: 1, Type: "stdout", Data: "second attempt", Ts: afterExpiry}}, 1)
	mustAppendMongoRunnerEvents(t, store, second.ID, "second-runner", second.Attempt, afterExpiry,
		[]domain.RunnerTaskEvent{{Seq: 1, Type: "stdout", Data: "duplicate second attempt", Ts: afterExpiry}}, 0)
	all := store.RunnerTaskEvents(task.ID)
	if len(all) != 4 || all[0].Seq != 1 || all[0].Data != "first attempt" ||
		all[2].Seq != firstCursor || all[2].Data != late[0].Data ||
		all[3].Seq != domain.RunnerEventSequenceLimit+1 || all[3].Data != "second attempt" {
		t.Fatalf("attempt history did not preserve a global event cursor: events=%d", len(all))
	}
	if got := store.RunnerTaskEventsAfter(task.ID, firstCursor); len(got) != 1 || got[0] != all[3] {
		t.Fatalf("previous-attempt cursor cannot see the next attempt: events=%d", len(got))
	}

	const report = "out/report.txt"
	blobID := domain.RunnerOutputBlobID(task.ID, report, second.Attempt)
	blob, err := runs.SaveArtifactBlob(ctx, run.ID, blobID, bytes.NewBufferString("the second runner's report"))
	if err != nil {
		t.Fatal(err)
	}
	exit := 0
	outputs := &domain.RunnerTaskOutputs{
		FileBlobs:  map[string]domain.ArtifactBlob{report: blob},
		Files:      map[string]string{"summary.txt": "verified"},
		TooLarge:   []string{"old.log"},
		FileErrors: map[string]string{"missing.txt": "not produced"},
		Patches:    map[string]string{"api": "diff inventory"},
		Recovered:  []string{"summary.txt"},
		Facts:      &domain.RunnerWorkspaceFacts{Frontend: true, FrontendEvidence: "ui/package.json"},
	}
	if err := store.StartRunnerTask(second.ID, "second-runner", second.Attempt, afterExpiry); err != nil {
		t.Fatal(err)
	}
	if err := store.CompleteRunnerTask(second.ID, "second-runner", second.Attempt, domain.RunnerTaskSuccess,
		&exit, "done", "", map[string]string{"decision": "accepted"}, outputs, afterExpiry); err != nil {
		t.Fatal(err)
	}
	saved, ok := store.RunnerTask(task.ID)
	if !ok || saved.Status != domain.RunnerTaskSuccess || saved.Attempt != 2 || saved.RunID != run.ID ||
		saved.NodeID != "build" || saved.ExitCode == nil || *saved.ExitCode != 0 || saved.Result != "done" ||
		saved.Artifacts["decision"] != "accepted" || saved.Outputs == nil || saved.Outputs.FileBlobs[report] != blob ||
		saved.Outputs.Files["summary.txt"] != "verified" || saved.Outputs.Patches["api"] != "diff inventory" ||
		len(saved.Outputs.TooLarge) != 1 || saved.Outputs.TooLarge[0] != "old.log" ||
		saved.Outputs.FileErrors["missing.txt"] != "not produced" || len(saved.Outputs.Recovered) != 1 ||
		saved.Outputs.Recovered[0] != "summary.txt" || saved.Outputs.Facts == nil ||
		!saved.Outputs.Facts.Frontend || saved.Outputs.Facts.FrontendEvidence != "ui/package.json" {
		t.Fatal("completion did not preserve runner output metadata and artifact reference")
	}
	if saved.StartedAt == nil || !saved.StartedAt.Equal(started) {
		t.Fatal("reclaim changed the original start timestamp")
	}
	mustSeeTerminalMongoRunnerTask(t, saved, afterExpiry)
	mustSeeOutstandingMongoRunnerWork(t, store, run.ID, false)
	mustRejectMongoRunnerWrites(t, store, second.ID, "second-runner", second.Attempt, afterExpiry)
}

func TestMongoRunnerTaskStableIDRequeueKeepsLifetimeFence(t *testing.T) {
	_, store, _ := newMongoRunnerTaskFixture(t, nil)
	now := time.Now().UTC().Truncate(time.Millisecond)
	task := domain.RunnerTask{
		ID: "stable-cleanup", Provider: "codex", RunID: "cleanup-run", RunnerID: "cleaner",
		Action: "cleanup_run", Prompt: "first cleanup", MaxAttempts: 1, CreatedAt: now,
	}
	mustPutMongoRunnerTask(t, store, task)
	first := mustClaimMongoRunnerTask(t, store, "cleaner", "codex", task.ID, now)
	mustAppendMongoRunnerEvents(t, store, first.ID, "cleaner", first.Attempt, now,
		[]domain.RunnerTaskEvent{{Seq: 1, Data: "first cleanup event"}}, 1)
	if err := store.CompleteRunnerTask(first.ID, "cleaner", first.Attempt, domain.RunnerTaskSuccess,
		nil, "first cleanup complete", "", nil, nil, now); err != nil {
		t.Fatal(err)
	}

	task.Prompt = "new cleanup"
	task.CreatedAt = now.Add(time.Second)
	mustPutMongoRunnerTask(t, store, task)
	if got, ok := store.RunnerTask(task.ID); !ok || got.Status != domain.RunnerTaskQueued || got.Attempt != first.Attempt || got.Result != "" {
		t.Fatal("requeue of a stable task ID reset the attempt fence or retained the old completion")
	}
	second := mustClaimMongoRunnerTask(t, store, "cleaner", "codex", task.ID, task.CreatedAt)
	if second.Attempt != first.Attempt+1 || second.MaxAttempts < second.Attempt || second.Prompt != task.Prompt {
		t.Fatal("stable task ID did not get a new leased attempt and retry budget")
	}
	// Replaying the enqueue during active execution cannot move the task
	// back to queued or reset its lease, regardless of whether it reports an error.
	_ = store.PutRunnerTask(task)
	active, ok := store.RunnerTaskControl(task.ID)
	if !ok || !active.HasLiveLease("cleaner", second.Attempt, task.CreatedAt) {
		t.Fatal("stale enqueue overwrote an active lease")
	}
	mustRejectMongoRunnerWrites(t, store, task.ID, "cleaner", first.Attempt, task.CreatedAt)
	mustAppendMongoRunnerEvents(t, store, second.ID, "cleaner", second.Attempt, task.CreatedAt,
		[]domain.RunnerTaskEvent{{Seq: 1, Data: "second cleanup event"}}, 1)
	events := store.RunnerTaskEventsAfter(task.ID, 1)
	if len(events) != 1 || events[0].Seq <= 1 || events[0].Data != "second cleanup event" {
		t.Fatal("stable task ID did not preserve its cursor across legitimate requeue")
	}
}

func TestMongoRunnerTaskBulkCancelScopesRunAndWaitsForAcknowledgement(t *testing.T) {
	_, store, _ := newMongoRunnerTaskFixture(t, nil)
	now := time.Now().UTC().Truncate(time.Millisecond)
	const runID = "cancel-dispatch"
	for _, row := range []struct {
		id, run string
		age     time.Duration
	}{{"live-running", runID, 4 * time.Second}, {"live-leased", runID, 3 * time.Second},
		{"queued-to-cancel", runID, 2 * time.Second}, {"other-run-task", "other-dispatch", time.Second}} {
		mustPutMongoRunnerTask(t, store, domain.RunnerTask{
			ID: row.id, Provider: "codex", RunID: row.run, MaxAttempts: 1,
			Prompt: "test cancel", Invocation: mongoRunnerInvocation(row.run), CreatedAt: now.Add(-row.age),
		})
	}
	running := mustClaimMongoRunnerTask(t, store, "runner-one", "codex", "live-running", now)
	leased := mustClaimMongoRunnerTask(t, store, "runner-two", "codex", "live-leased", now)
	if err := store.StartRunnerTask(running.ID, "runner-one", running.Attempt, now); err != nil {
		t.Fatal(err)
	}
	affected, err := store.CancelRunnerTasksForRun(runID, now)
	if err != nil || len(affected) != 3 {
		t.Fatalf("cancel run affected %v: %v", affected, err)
	}
	want := map[string]bool{running.ID: true, leased.ID: true, "queued-to-cancel": true}
	for _, id := range affected {
		if !want[id] {
			t.Fatalf("cancel touched an unrelated or duplicate task %q", id)
		}
		delete(want, id)
	}
	queued, ok := store.RunnerTask("queued-to-cancel")
	if !ok || queued.Status != domain.RunnerTaskCanceled || queued.DesiredState != "" {
		t.Fatal("queued task did not go straight to canceled")
	}
	mustSeeTerminalMongoRunnerTask(t, queued, now)
	other, ok := store.RunnerTask("other-run-task")
	if !ok || other.Status != domain.RunnerTaskQueued || other.Invocation == nil || other.Invocation.CodexAPIKey == "" {
		t.Fatal("bulk cancel affected another run")
	}
	active, err := store.ActiveRunnerTasksForRun(runID)
	if err != nil || len(active) != 2 {
		t.Fatalf("active tasks after cancel=%d error=%v", len(active), err)
	}
	for _, task := range active {
		control, ok := store.RunnerTaskControl(task.ID)
		if !ok || control.DesiredState != domain.RunnerTaskDesiredCancel || control.LeaseOwner == "" || control.Invocation != nil {
			t.Fatal("live task did not expose pending cancel in its control state")
		}
	}
	renewedAt := now.Add(time.Second)
	desired, err := store.RenewRunnerTaskLease(running.ID, "runner-one", running.Attempt, time.Minute, renewedAt)
	if err != nil || desired != domain.RunnerTaskDesiredCancel {
		t.Fatalf("renewal did not return the cancel instruction: %q %v", desired, err)
	}
	if err := store.CompleteRunnerTask(running.ID, "runner-one", running.Attempt, domain.RunnerTaskCanceled, nil, "", "", nil, nil, renewedAt); err != nil {
		t.Fatal(err)
	}
	acknowledged, ok := store.RunnerTask(running.ID)
	if !ok || acknowledged.Status != domain.RunnerTaskCanceled {
		t.Fatal("runner cancellation acknowledgement missing")
	}
	mustSeeTerminalMongoRunnerTask(t, acknowledged, renewedAt)
	mustSeeOutstandingMongoRunnerWork(t, store, runID, true)

	sweptAt := now.Add(time.Minute + time.Second)
	recovered, err := store.ExpireRunnerTasks(sweptAt)
	if err != nil || len(recovered) != 1 || recovered[0].ID != leased.ID ||
		recovered[0].Status != domain.RunnerTaskFailed || recovered[0].Error != runnertaskstore.LeaseExpiredFailure {
		t.Fatalf("unacknowledged final attempt must record a lease failure: recovered=%d error=%v", len(recovered), err)
	}
	mustSeeTerminalMongoRunnerTask(t, recovered[0], sweptAt)
	if active, err := store.ActiveRunnerTasksForRun(runID); err != nil || len(active) != 0 {
		t.Fatalf("expired task is still in the active set: active=%d error=%v", len(active), err)
	}
	mustSeeOutstandingMongoRunnerWork(t, store, runID, true)
	mustSeeOutstandingMongoRunnerWork(t, store, "missing-dispatch", false)
}

func TestMongoRunnerTaskLargeSkillPayloadAndLightControlRead(t *testing.T) {
	var watchControl atomic.Bool
	var controlReads atomic.Int64
	var oversizedReply atomic.Bool
	monitor := &event.CommandMonitor{
		Succeeded: func(_ context.Context, command *event.CommandSucceededEvent) {
			if !watchControl.Load() {
				return
			}
			switch command.CommandName {
			case "find", "getMore", "aggregate":
				controlReads.Add(1)
				if len(command.Reply) > 64<<10 {
					oversizedReply.Store(true)
				}
			}
		},
	}
	ctx, store, db := newMongoRunnerTaskFixture(t, monitor)
	now := time.Now().UTC().Truncate(time.Millisecond)
	const secret = "fixture-transient-credential"
	const skillID = "analysis-skill"
	const fileBytes = 9 << 20
	source := transferBytes(2 * fileBytes)
	skillFiles := map[string][]byte{"fixtures/first.bin": source[:fileBytes], "fixtures/second.bin": source[fileBytes:]}
	invocation := mongoRunnerInvocation("large-skill-run")
	invocation.Assets = domain.AgentAssetBundle{
		Skills:     []domain.SkillDefinition{{ID: skillID, Name: "large fixture"}},
		SkillFiles: map[string]map[string][]byte{skillID: skillFiles},
	}
	invocation.GitSSHKeys = map[string]string{"ssh://git.example.invalid/unit": secret}
	invocation.GitHTTPCredentials = map[string]domain.GitHTTPExecutionCredential{"https://git.example.invalid/unit": {Token: secret}}
	task := domain.RunnerTask{
		ID: "runner-large-skills", Provider: "codex", RunID: invocation.RunID, Prompt: "compile fixture",
		CreatedAt: now, Invocation: invocation, ProjectCredentialIDs: []string{"fixture-credential-id"},
		GitSSHKnownHosts: &domain.GitSSHKnownHosts{Entries: secret}, ProjectCredentialEnv: map[string]string{"FIXTURE_CREDENTIAL": secret},
	}
	mustPutMongoRunnerTask(t, store, task)
	var header runnerTaskDoc
	if err := db.Collection(runnerTasks).FindOne(ctx, idFilter(task.ID)).Decode(&header); err != nil {
		t.Fatal("read large task header:", err)
	}
	if header.Payload.Size <= 16<<20 || header.Payload.Parts < 2 {
		t.Fatalf("fixture did not exercise chunked payload storage: %d bytes in %d parts", header.Payload.Size, header.Payload.Parts)
	}
	requireCount(t, ctx, db.Collection(runnerTaskPayloads), runnerPayloadFilter(header.Payload.ID), header.Payload.Parts)
	check := func(saved domain.RunnerTask) {
		t.Helper()
		if saved.Invocation == nil || len(saved.Invocation.Assets.SkillFiles[skillID]) != len(skillFiles) {
			t.Fatal("large skill payload did not persist")
		}
		for path, want := range skillFiles {
			if !bytes.Equal(saved.Invocation.Assets.SkillFiles[skillID][path], want) {
				t.Fatalf("stored binary skill file does not match fixture at %s", path)
			}
		}
		if saved.GitSSHKnownHosts != nil || saved.ProjectCredentialEnv != nil ||
			saved.Invocation.GitSSHKeys != nil || saved.Invocation.GitHTTPCredentials != nil ||
			len(saved.ProjectCredentialIDs) != 1 || saved.ProjectCredentialIDs[0] != "fixture-credential-id" ||
			saved.Invocation.CodexAPIKey != invocation.CodexAPIKey {
			t.Fatal("durable task mixed claim-only credentials with queued configuration")
		}
	}
	read, ok := store.RunnerTask(task.ID)
	if !ok || read.Prompt != task.Prompt {
		t.Fatal("cannot read stored large task")
	}
	check(read)
	list := store.RunnerTasks()
	if len(list) != 1 {
		t.Fatalf("task listing omitted large task: entries=%d", len(list))
	}
	check(list[0])
	claimed := mustClaimMongoRunnerTask(t, store, "runner-big", "codex", task.ID, now)
	check(claimed)
	watchControl.Store(true)
	control, ok := store.RunnerTaskControl(task.ID)
	watchControl.Store(false)
	if !ok || control.ID != task.ID || control.Invocation != nil || control.Prompt != "" ||
		!control.HasLiveLease("runner-big", claimed.Attempt, now) || controlReads.Load() != 1 || oversizedReply.Load() {
		t.Fatalf("control read fetched or hydrated the heavy payload: reads=%d oversized=%v found=%v",
			controlReads.Load(), oversizedReply.Load(), ok)
	}
}

func TestMongoRunnerTaskPayloadOmitsClaimOnlyValuesAndReplacesScrubbedChunks(t *testing.T) {
	ctx, store, db := newMongoRunnerTaskFixture(t, nil)
	const temporary = "fixture-transient-value"
	task := domain.RunnerTask{
		ID: "payload-credentials", Provider: "codex", RunID: "credential-run",
		GitSSHKnownHosts:     &domain.GitSSHKnownHosts{Entries: temporary},
		ProjectCredentialEnv: map[string]string{"FIXTURE": temporary},
		Invocation:           mongoRunnerInvocation("credential-run"),
	}
	task.Invocation.GitSSHKeys = map[string]string{"ssh://git.example.invalid/fixture": temporary}
	task.Invocation.GitHTTPCredentials = map[string]domain.GitHTTPExecutionCredential{
		"https://git.example.invalid/fixture": {Token: temporary},
	}
	mustPutMongoRunnerTask(t, store, task)
	before, raw := readSmallMongoRunnerPayload(t, ctx, db, task.ID)
	if bytes.Contains(raw, []byte(temporary)) || !bytes.Contains(raw, []byte(task.Invocation.CodexAPIKey)) {
		t.Fatal("queued durable payload did not separate claim-only data from actionable credentials")
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	if err := store.CancelRunnerTask(task.ID, now); err != nil {
		t.Fatal(err)
	}
	after, raw := readSmallMongoRunnerPayload(t, ctx, db, task.ID)
	if after.ID == before.ID || bytes.Contains(raw, []byte(task.Invocation.CodexAPIKey)) ||
		bytes.Contains(raw, []byte(task.Invocation.Repositories[0].GitToken)) ||
		bytes.Contains(raw, []byte(task.Invocation.Repositories[1].GitToken)) {
		t.Fatal("canceled task retained credentials in its current payload")
	}
	requireCount(t, ctx, db.Collection(runnerTaskPayloads), runnerPayloadFilter(before.ID), 0)
}

func readSmallMongoRunnerPayload(t *testing.T, ctx context.Context, db *mongo.Database, id string) (runnerTaskPayloadRef, []byte) {
	t.Helper()
	var task runnerTaskDoc
	if err := db.Collection(runnerTasks).FindOne(ctx, idFilter(id)).Decode(&task); err != nil {
		t.Fatal("read runner task header:", err)
	}
	if task.Payload.Parts != 1 {
		t.Fatalf("expected a single part for the credential fixture, got %d", task.Payload.Parts)
	}
	var part runnerTaskPayloadPart
	if err := db.Collection(runnerTaskPayloads).FindOne(ctx, runnerPayloadFilter(task.Payload.ID)).Decode(&part); err != nil {
		t.Fatal("read runner task payload:", err)
	}
	return task.Payload, part.Data
}

func newMongoRunnerTaskFixture(t *testing.T, monitor *event.CommandMonitor) (context.Context, *RunnersRepo, *mongo.Database) {
	t.Helper()
	ctx, db := testDatabase(t, monitor)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	repo, err := OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, repo, db
}

func mongoRunnerInvocation(runID string) *domain.RunnerInvocation {
	return &domain.RunnerInvocation{
		RunID: runID, OutputFiles: []string{"out/report.txt"}, ReportOutputs: true,
		CredentialSource: domain.RuntimeAuthPersonal, CodexAPIKey: "fixture-codex-provider",
		ClaudeCodeAPIKey: "fixture-claude-provider", CodeBuddyAPIKey: "fixture-codebuddy-provider",
		AgentCLIAPIKey: "fixture-agent-cli", AgentCLIBaseURL: "https://agent.example.invalid",
		GitSSHUserID: 42, GitHTTPUserID: 42,
		Repository: &domain.RunnerRepository{CloneURL: "https://git.example.invalid/legacy", GitToken: "fixture-legacy-checkout"},
		Repositories: []domain.RunnerRepository{
			{CloneURL: "https://git.example.invalid/web", Dir: "web", GitToken: "fixture-web-checkout"},
			{CloneURL: "https://git.example.invalid/api", Dir: "api", GitToken: "fixture-api-checkout"},
		},
	}
}

func mustPutMongoRunnerTask(t *testing.T, store runnertaskstore.Store, task domain.RunnerTask) {
	t.Helper()
	if err := store.PutRunnerTask(task); err != nil {
		t.Fatalf("enqueue %q: %v", task.ID, err)
	}
}

func mustClaimMongoRunnerTask(t *testing.T, store runnertaskstore.Store, runner, provider, id string, now time.Time) domain.RunnerTask {
	t.Helper()
	task, found, err := store.ClaimRunnerTask(runner, []string{provider}, now, time.Minute, true)
	if err != nil || !found || task.ID != id || !task.HasLiveLease(runner, task.Attempt, now) {
		t.Fatalf("claim for %q got %q, wanted %q: found=%v error=%v", runner, task.ID, id, found, err)
	}
	return task
}

func mustAppendMongoRunnerEvents(t *testing.T, store runnertaskstore.Store, id, runner string, attempt int, now time.Time, events []domain.RunnerTaskEvent, want int) {
	t.Helper()
	if got, err := store.AppendLeasedRunnerTaskEvents(id, runner, attempt, now, events); err != nil || got != want {
		t.Fatalf("attempt %d accepted %d events, want %d: %v", attempt, got, want, err)
	}
}

func mustRejectMongoRunnerWrites(t *testing.T, store runnertaskstore.Store, id, runner string, attempt int, now time.Time) {
	t.Helper()
	if err := store.StartRunnerTask(id, runner, attempt, now); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("start accepted a fenced write: %v", err)
	}
	if _, err := store.RenewRunnerTaskLease(id, runner, attempt, time.Minute, now); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("renew accepted a fenced write: %v", err)
	}
	if _, err := store.AppendLeasedRunnerTaskEvents(id, runner, attempt, now,
		[]domain.RunnerTaskEvent{{Seq: 17, Type: "stdout", Data: "must be rejected", Ts: now}}); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("events accepted a fenced write: %v", err)
	}
	if err := store.CompleteRunnerTask(id, runner, attempt, domain.RunnerTaskSuccess, nil, "", "", nil, nil, now); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("complete accepted a fenced write: %v", err)
	}
}

func mustSeeTerminalMongoRunnerTask(t *testing.T, saved domain.RunnerTask, now time.Time) {
	t.Helper()
	if saved.LeaseOwner != "" || saved.LeaseUntil != nil || saved.CompletedAt == nil || !saved.CompletedAt.Equal(now) {
		t.Fatalf("terminal task %q retained a live lease or lacks completion", saved.ID)
	}
	inv := saved.Invocation
	if inv == nil || inv.CodexAPIKey != "" || inv.ClaudeCodeAPIKey != "" || inv.CodeBuddyAPIKey != "" ||
		inv.AgentCLIAPIKey != "" || inv.AgentCLIBaseURL != "" || inv.GitSSHUserID != 0 ||
		inv.GitHTTPUserID != 0 || inv.Repository == nil || inv.Repository.GitToken != "" || len(inv.Repositories) != 2 {
		t.Fatalf("terminal task %q did not scrub actionable credentials or retain metadata", saved.ID)
	}
	for _, checkout := range inv.Repositories {
		if checkout.GitToken != "" || checkout.CloneURL == "" || checkout.Dir == "" {
			t.Fatalf("terminal task %q did not retain checkout metadata without its credentials", saved.ID)
		}
	}
}

func mustSeeOutstandingMongoRunnerWork(t *testing.T, store runnertaskstore.Store, runID string, want bool) {
	t.Helper()
	if outstanding, err := store.OutstandingDispatchRunnerWork(runID); err != nil || outstanding != want {
		t.Fatalf("outstanding work for %q = %v, want %v: %v", runID, outstanding, want, err)
	}
}

func TestMongoRunnerTaskV4CatalogResumesAfterIndexConflict(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	migrations, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if err := installMigrations(ctx, db, migrations[:3]); err != nil {
		t.Fatal(err)
	}
	before, err := readHistory(ctx, db, migrations[:3])
	if err != nil || len(before) != 3 {
		t.Fatalf("read v3 migration history: versions=%d error=%v", len(before), err)
	}
	legacy := &RunsRepo{db: db}
	frozen := createTransferRun(t, ctx, legacy, "v3-execution", "v3-frozen-run")
	if _, err := OpenRunnersRepo(ctx, db); err == nil {
		t.Fatal("runner storage opened without its v4 catalog")
	}
	if len(migrations[3].Indexes) == 0 {
		t.Fatal("runner catalog has no indexes")
	}
	index := migrations[3].Indexes[0]
	collection := db.Collection(index.Collection)
	if _, err := collection.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys:    bson.D{{Key: "fixture_conflict_key", Value: 1}},
		Options: options.Index().SetName(index.Name),
	}); err != nil {
		t.Fatal(err)
	}
	if err := InstallDispatchCatalog(ctx, db); err == nil {
		t.Fatal("v4 accepted a same-name index with incompatible keys")
	}
	requireCount(t, ctx, db.Collection(schemaHistory), idFilter(4), 0)
	if err := collection.Indexes().DropOne(ctx, index.Name); err != nil {
		t.Fatal(err)
	}
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatalf("reinstall v4 after removing the index conflict: %v", err)
	}
	requireCount(t, ctx, db.Collection(schemaHistory), idFilter(4), 1)
	after, err := readHistory(ctx, db, migrations)
	if err != nil || len(after) != schemaVersion {
		t.Fatalf("read upgraded v4 migration history: versions=%d error=%v", len(after), err)
	}
	for i, migration := range before {
		if migration != after[i] {
			t.Fatalf("v4 changed prior migration version %d", migration.Version)
		}
	}
	runs, err := OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	retained, err := runs.RunForDispatch(frozen.ExecutionContext.ProjectID, frozen.ID, "")
	if err != nil || !sameRun(frozen, retained) {
		t.Fatalf("v4 did not preserve the v3 dispatch and run: %v", err)
	}
	opened, err := OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatalf("open Runner store after migration: %v", err)
	}
	mustPutMongoRunnerTask(t, opened, domain.RunnerTask{ID: "v4-first-task", Provider: "codex"})
	mustClaimMongoRunnerTask(t, opened, "v4-first-runner", "codex", "v4-first-task", time.Now().UTC())
}
