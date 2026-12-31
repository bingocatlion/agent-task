// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoFixedDispatchHeartbeatConflictsWithRunnerFence(t *testing.T) {
	var armed atomic.Bool
	var fences atomic.Int32
	fenceReady, proceed := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(proceed) })
	defer release()
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, event *event.CommandStartedEvent) {
		if !armed.Load() || event.CommandName != "findAndModify" ||
			event.Command.Lookup("findAndModify").StringValue() != runnerRegistryEntries {
			return
		}
		// The dispatch fence sets admission_fence with an update pipeline.
		// Heartbeat's registry guard uses an ordinary update document.
		pipeline, ok := event.Command.Lookup("update").ArrayOK()
		if !ok {
			return
		}
		steps, err := pipeline.Values()
		if err != nil || len(steps) == 0 {
			return
		}
		set, ok := steps[0].Document().Lookup("$set").DocumentOK()
		if !ok || set.Lookup("admission_fence").Type != bson.TypeObjectID {
			return
		}
		if fences.Add(1) == 1 {
			close(fenceReady)
			select {
			case <-proceed:
			case <-ctx.Done():
			}
		}
	}}
	fixture := newMongoFixedTargetFixture(t, monitor)
	const project, runner = "heartbeat-fence-project", "heartbeat-fence-runner"
	const owner int64 = 30
	fixture.project(t, project, owner)
	fixture.runner(t, runner, owner, 1)
	fixture.share(t, runner, owner, project)
	detailed := runstore.WithDispatchTimingDetails(fixture.ctx)
	group := []*fixedDispatchRequest{
		testFixedDispatchRequest(detailed, project, "hb-fence-first", "hb-fence-first", runner, owner),
		testFixedDispatchRequest(detailed, project, "hb-fence-next", "hb-fence-next", runner, owner),
	}
	armed.Store(true)
	go fixture.runs.executeFixedDispatchGroup(runstore.RunnerAdmissionBucketKey(runner), group)
	waitForFixedDispatchResult(t, fenceReady)

	current, ok := fixture.runners.Runner(runner)
	if !ok {
		t.Fatal("missing Runner before the independent heartbeat")
	}
	now := time.Now().UTC()
	if err := fixture.runners.RunnerHeartbeat(runner, current.Runtimes, "diagnostic-heartbeat", current.NativeSandboxAvailable,
		now, now.Add(time.Hour)); err != nil {
		t.Fatalf("heartbeat before sending the dispatch authorization fence: %v", err)
	}
	current, ok = fixture.runners.Runner(runner)
	if !ok || current.RunnerVersion != "diagnostic-heartbeat" {
		t.Fatal("independent heartbeat did not persist before the first fence")
	}
	requireCount(t, fixture.ctx, fixture.runs.db.Collection(dispatchCommands), bson.D{}, 0)
	release()

	for i, request := range group {
		outcome := waitForFixedDispatchResult(t, request.done)
		state := "held"
		if i == 1 {
			state = "queued"
		}
		if outcome.err != nil || !outcome.result.created || outcome.result.run.ID != request.run.ID || outcome.result.run.AdmissionState != state {
			t.Fatalf("member %d did not settle in FIFO order after retry: error=%v, state=%q", i, outcome.err, outcome.result.run.AdmissionState)
		}
		if outcome.details["mongo_write_conflict_runner"] <= 0 || outcome.details["mongo_write_conflict_bucket"] != 0 {
			t.Fatalf("member %d did not record the conflict at the Runner fence: %+v", i, outcome.details)
		}
		replay, err := fixture.runs.RunForDispatch(project, request.entry.ID.Key, request.entry.Fingerprint)
		if err != nil || replay.ID != request.run.ID {
			t.Fatalf("member %d replay changed after conflict: id=%q error=%v", i, replay.ID, err)
		}
	}
	if got := fences.Load(); got != 2 {
		t.Fatalf("expected one deferred fence and one fresh fence on retry: %d", got)
	}
	requireCount(t, fixture.ctx, fixture.runs.db.Collection(dispatchCommands), bson.D{}, 2)
	t.Log("mongo-heartbeat-fence heartbeat_committed_first=true observed_runner_write_conflict=true one_group_retry=true fifo_and_exact_replay_preserved=true")
}
