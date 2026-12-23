// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoFixedDispatchBatchCommitsBeforeAcknowledging(t *testing.T) {
	var enabled, firstBucket atomic.Bool
	var commits, queueReads atomic.Int32
	leaderEntered, allowLeader := make(chan struct{}), make(chan struct{})
	groupCommit, allowGroup := make(chan struct{}), make(chan struct{})
	releaseLeader := sync.OnceFunc(func() { close(allowLeader) })
	releaseGroup := sync.OnceFunc(func() { close(allowGroup) })
	defer releaseLeader()
	defer releaseGroup()
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, cmd *event.CommandStartedEvent) {
		if !enabled.Load() {
			return
		}
		switch {
		case cmd.CommandName == "find" && cmd.Command.Lookup("find").StringValue() == runSnapshots:
			filter, _ := cmd.Command.Lookup("filter").DocumentOK()
			if _, combined := filter.Lookup("$or").ArrayOK(); combined {
				queueReads.Add(1)
			}
		case cmd.CommandName == "update" && cmd.Command.Lookup("update").StringValue() == admissionGates && firstBucket.CompareAndSwap(false, true):
			close(leaderEntered)
			select {
			case <-allowLeader:
			case <-ctx.Done():
			}
		case cmd.CommandName == "commitTransaction" && commits.Add(1) == 2:
			close(groupCommit)
			select {
			case <-allowGroup:
			case <-ctx.Done():
			}
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	const project, runner = "dispatch-batch-project", "dispatch-batch-runner"
	const owner int64 = 30
	f.project(t, project, owner)
	f.runner(t, runner, owner, 1)
	f.share(t, runner, owner, project)
	peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	bucket := runstore.RunnerAdmissionBucketKey(runner)

	type response struct {
		run     domain.Run
		created bool
		err     error
		batch   time.Duration
	}
	submit := func(ctx context.Context, key string) <-chan response {
		out := make(chan response, 1)
		go func() {
			var result response
			observe := func(stage string, elapsed time.Duration) {
				if stage == "mongo_admission_batch" {
					result.batch = elapsed
				}
			}
			result.run, result.created, result.err = f.runs.CreateDispatchedRun(runstore.WithDispatchTiming(ctx, observe),
				fixedTargetRun(key, project, runner, owner), fixtureDispatch(project, key), FixedTargetSettings{})
			out <- result
		}()
		return out
	}
	enabled.Store(true)
	leader := submit(f.ctx, "batch-leader")
	waitForFixedDispatchResult(t, leaderEntered)

	cancelCtx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	keys := []string{"batch-first", "batch-cancelled-after-admission", "batch-third"}
	responses := make([]<-chan response, 0, len(keys))
	for i, key := range keys {
		ctx := f.ctx
		if i == 1 {
			ctx = cancelCtx
		}
		responses = append(responses, submit(ctx, key))
		waitForFixedDispatchWaiters(t, &f.runs.fixedDispatchLanes, bucket, i+1)
	}
	releaseLeader()
	if result := waitForFixedDispatchResult(t, leader); result.err != nil || !result.created || result.run.AdmissionState != "held" {
		t.Fatalf("fixture leader did not reserve its slot: %+v", result)
	}
	waitForFixedDispatchResult(t, groupCommit)
	if queueReads.Load() != 2 {
		t.Fatalf("leader and full queued group should each read the combined queue once: got %d", queueReads.Load())
	}
	cancel()
	for _, result := range responses {
		select {
		case outcome := <-result:
			t.Fatalf("group acknowledged a member before majority commit: %+v", outcome)
		default:
		}
	}
	releaseGroup()
	for i, result := range responses {
		outcome := waitForFixedDispatchResult(t, result)
		if outcome.err != nil || !outcome.created || outcome.run.ID != keys[i] || outcome.run.AdmissionState != "queued" || outcome.batch <= 0 {
			t.Fatalf("group did not durably acknowledge %q: %+v", keys[i], outcome)
		}
		replay, created, err := peer.CreateDispatchedRunContext(f.ctx,
			fixedTargetRun("peer-candidate", project, runner, owner), fixtureDispatch(project, keys[i]))
		if err != nil || created || replay.ID != keys[i] {
			t.Fatalf("independent client did not replay the committed original %q: run=%q created=%t err=%v", keys[i], replay.ID, created, err)
		}
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 4)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "held"), 1)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "queued"), 3)
}

func TestMongoFixedDispatchBatchSemanticRollbackDoesNotAcknowledge(t *testing.T) {
	var armed atomic.Bool
	aborting, allowAbort := make(chan struct{}), make(chan struct{})
	releaseAbort := sync.OnceFunc(func() { close(allowAbort) })
	defer releaseAbort()
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, cmd *event.CommandStartedEvent) {
		if cmd.CommandName != "abortTransaction" || !armed.CompareAndSwap(true, false) {
			return
		}
		close(aborting)
		select {
		case <-allowAbort:
		case <-ctx.Done():
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	const project, runner = "dispatch-rollback-project", "dispatch-rollback-runner"
	const owner int64 = 30
	f.project(t, project, owner)
	f.runner(t, runner, owner, 1)
	f.share(t, runner, owner, project)
	peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	bucket := runstore.RunnerAdmissionBucketKey(runner)

	existing := fixtureDispatch(project, "owned-key")
	original, created, err := peer.CreateDispatchedRunContext(f.ctx, fixedTargetRun("existing", project, runner, owner), existing)
	if err != nil || !created || original.ID != "existing" {
		t.Fatalf("seed original: run=%q created=%t err=%v", original.ID, created, err)
	}
	group := []*fixedDispatchRequest{
		testFixedDispatchRequest(f.ctx, project, "rollback-first", "rollback-first", runner, owner),
		testFixedDispatchRequest(f.ctx, project, "conflicting-input", existing.DispatchKey, runner, owner),
		testFixedDispatchRequest(f.ctx, project, "rollback-third", "rollback-third", runner, owner),
	}
	group[1].entry.Fingerprint += "-different"
	group[1].dispatch.Fingerprint = group[1].entry.Fingerprint
	armed.Store(true)
	go f.runs.executeFixedDispatchGroup(bucket, group)
	waitForFixedDispatchResult(t, aborting)
	for _, request := range group {
		select {
		case outcome := <-request.done:
			t.Fatalf("group acknowledged %q before its transaction was rolled back: %+v", request.run.ID, outcome)
		default:
		}
	}
	if _, err := peer.RunForDispatch(project, group[0].dispatch.DispatchKey, group[0].dispatch.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("a peer observed the uncommitted first command: %v", err)
	}
	releaseAbort()
	for i, request := range group {
		outcome := waitForFixedDispatchResult(t, request.done)
		if i == 1 {
			if !errors.Is(outcome.err, runstore.ErrRunDispatchConflict) || outcome.result.created {
				t.Fatalf("conflicting entry changed its individual outcome: %+v", outcome)
			}
			continue
		}
		if outcome.err != nil || !outcome.result.created || outcome.result.run.ID != request.run.ID ||
			outcome.result.run.AdmissionState != "queued" || outcome.batch <= 0 {
			t.Fatalf("group rollback stranded valid %q: %+v", request.run.ID, outcome)
		}
		if replay, err := peer.RunForDispatch(project, request.dispatch.DispatchKey, request.dispatch.Fingerprint); err != nil || replay.ID != request.run.ID {
			t.Fatalf("peer received invalid replay for %q: run=%q err=%v", request.run.ID, replay.ID, err)
		}
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 3)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "held"), 1)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "queued"), 2)
}

func TestMongoFixedDispatchGroupAdmissionSnapshotScope(t *testing.T) {
	var empty dispatchAdmissionSnapshot
	if empty.matches("runner:one", 2, []string{"project-a"}) {
		t.Fatal("an empty snapshot was considered reusable")
	}
	snapshot := dispatchAdmissionSnapshot{bucket: "runner:one", limit: 2, autoProjects: []string{"project-a"}}
	if !snapshot.matches("runner:one", 2, []string{"project-a"}) {
		t.Fatal("the exact admission scope was not recognized")
	}
	for _, tc := range []struct {
		name, bucket string
		limit        int
		autoProjects []string
	}{
		{"limit changed", "runner:one", 3, []string{"project-a"}},
		{"bucket changed", "runner:two", 2, []string{"project-a"}},
		{"auto queue scope changed", "runner:one", 2, []string{"project-b"}},
		{"auto queue removed", "runner:one", 2, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if snapshot.matches(tc.bucket, tc.limit, tc.autoProjects) {
				t.Fatal("a changed admission scope retained the previous snapshot")
			}
		})
	}
}

func TestMongoFixedDispatchGroupAdmissionSnapshotMixedReplayAndRetry(t *testing.T) {
	var armed atomic.Bool
	var queueReads, heldCounts, projectFences, runnerFences atomic.Int64
	monitor := &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		if !armed.Load() {
			return
		}
		collection, _ := cmd.Command.Lookup(cmd.CommandName).StringValueOK()
		switch {
		case cmd.CommandName == "find" && collection == runSnapshots:
			filter, _ := cmd.Command.Lookup("filter").DocumentOK()
			if _, combined := filter.Lookup("$or").ArrayOK(); combined {
				queueReads.Add(1)
			}
		case cmd.CommandName == "aggregate" && collection == runSnapshots:
			heldCounts.Add(1)
		case cmd.CommandName == "findAndModify" && collection == projectEntries:
			projectFences.Add(1)
		case cmd.CommandName == "findAndModify" && collection == runnerRegistryEntries:
			runnerFences.Add(1)
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	const project, runner = "snapshot-admission-project", "snapshot-admission-runner"
	const owner, member int64 = 30, 31
	f.project(t, project, owner, domain.ProjectMember{UserID: member, Role: domain.ProjectRoleMember})
	f.runner(t, runner, owner, 2)
	f.share(t, runner, owner, project)

	original := f.create(t, "snapshot-admission-original", project, runner, member, FixedTargetSettings{}, "running")
	group := []*fixedDispatchRequest{
		testFixedDispatchRequest(f.ctx, project, "snapshot-admission-first", "snapshot-admission-first", runner, member),
		testFixedDispatchRequest(f.ctx, project, "snapshot-admission-replay-candidate", original.ID, runner, member),
		testFixedDispatchRequest(f.ctx, project, "snapshot-admission-third", "snapshot-admission-third", runner, member),
	}
	if width := fixedDispatchGroupWidth(group); width != 3 {
		t.Fatalf("requests are incompatible with one real admission group: width=%d", width)
	}

	var attempts int
	armed.Store(true)
	results, err := dispatchTransaction(f.ctx, f.runs.db.Client(), func(ctx context.Context) ([]dispatchResult, error) {
		attempts++
		results, err := f.runs.applyFixedDispatchGroup(ctx, group)
		if err == nil && attempts == 1 {
			// Force one actual abort and transaction retry after both new
			// snapshots changed the first attempt's admission view.
			return nil, errWriteRace
		}
		return results, err
	})
	armed.Store(false)
	if err != nil || attempts != 2 || len(results) != 3 {
		t.Fatalf("retried group results=%d attempts=%d err=%v", len(results), attempts, err)
	}
	if queueReads.Load() != 2 || heldCounts.Load() != 2 || projectFences.Load() != 2 || runnerFences.Load() != 4 {
		t.Fatalf("each attempt should read occupancy and fence project once and fence both Runner creates: queue=%d held=%d project=%d Runner=%d",
			queueReads.Load(), heldCounts.Load(), projectFences.Load(), runnerFences.Load())
	}
	if first, replay, third := results[0], results[1], results[2]; !first.created || first.run.ID != group[0].run.ID ||
		first.run.AdmissionState != "held" || replay.created || replay.run.ID != original.ID ||
		replay.run.AdmissionState != "held" || !third.created || third.run.ID != group[2].run.ID || third.run.AdmissionState != "queued" {
		t.Fatalf("group did not retain FIFO slots and exact replay across abort: %+v", results)
	}

	bucket := runstore.RunnerAdmissionBucketKey(runner)
	f.projectRole(t, project, member, domain.ProjectRoleViewer)
	revoked := []*fixedDispatchRequest{
		testFixedDispatchRequest(f.ctx, project, "snapshot-admission-revoked-replay", original.ID, runner, member),
		testFixedDispatchRequest(f.ctx, project, "snapshot-admission-revoked-create", "snapshot-admission-revoked-create", runner, member),
	}
	f.runs.executeFixedDispatchGroup(bucket, revoked)
	for _, request := range revoked {
		outcome := waitForFixedDispatchResult(t, request.done)
		if !errors.Is(outcome.err, runstore.ErrRunDispatchForbidden) || outcome.result.created || outcome.result.run.ID != "" {
			t.Fatalf("a new transaction reused project access after revocation for %q: %+v", request.run.ID, outcome)
		}
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 3)
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchKeys), bson.D{}, 3)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "held"), 2)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "queued"), 1)
}
