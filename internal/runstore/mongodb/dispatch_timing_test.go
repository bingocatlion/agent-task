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
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoExecutionDispatchTimingAggregatesAbandonedAttempts(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	for _, tc := range []struct {
		key     string
		retries int
	}{
		{key: "first-attempt"}, {key: "known-aborted-attempts", retries: 2},
	} {
		t.Run(tc.key, func(t *testing.T) {
			spans := make(map[string][]time.Duration)
			observed := runstore.WithDispatchTiming(ctx, func(stage string, elapsed time.Duration) {
				spans[stage] = append(spans[stage], elapsed)
			})
			entry := dispatchCommand{ID: dispatchID{ProjectID: "timed-dispatch-fixture", Key: tc.key}, AppliedAt: time.Now().UTC()}
			attempts := 0
			result, err := repo.applyDispatch(observed, entry, nil, func(context.Context) (createDispatchRun, error) {
				attempts++
				if attempts <= tc.retries {
					return nil, errWriteRace
				}
				return nil, nil
			})
			if err != nil || result.command.ID != entry.ID || attempts != tc.retries+1 {
				t.Fatalf("dispatch did not finish its expected transaction: attempts=%d err=%v", attempts, err)
			}
			total, retry := spans["mongo_transaction"], spans["mongo_retry"]
			if len(total) != 1 || total[0] <= 0 {
				t.Fatalf("expected one positive transaction duration, got %v", spans)
			}
			if tc.retries == 0 && len(retry) != 0 {
				t.Fatalf("a single attempt reported retry time: %v", spans)
			}
			if tc.retries == 2 && (len(retry) != 1 || retry[0] < 6*time.Millisecond || retry[0] >= total[0]) {
				t.Fatalf("the two abandoned attempts and backoffs did not produce one retry duration: %v", spans)
			}
		})
	}
}

func TestMongoFixedDispatchRetryTimingAttributesRunnerWriteConflict(t *testing.T) {
	var pause atomic.Bool
	atRunnerFence, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, cmd *event.CommandStartedEvent) {
		if cmd.CommandName != "findAndModify" || cmd.Command.Lookup("findAndModify").StringValue() != runnerRegistryEntries ||
			!pause.CompareAndSwap(true, false) {
			return
		}
		close(atRunnerFence)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	const project, runner = "timed-retry-project", "timed-retry-runner"
	const owner int64 = 30
	f.project(t, project, owner)
	f.runner(t, runner, owner, 2)
	f.share(t, runner, owner, project)
	peer, err := OpenRunnersRepo(f.ctx, f.runs.db)
	if err != nil {
		t.Fatal(err)
	}
	group := []*fixedDispatchRequest{
		testFixedDispatchRequest(f.ctx, project, "quiet", "quiet", runner, owner),
		testFixedDispatchRequest(runstore.WithDispatchTimingDetails(f.ctx), project, "detailed", "detailed", runner, owner),
	}
	pause.Store(true)
	go f.runs.executeFixedDispatchGroup(runstore.RunnerAdmissionBucketKey(runner), group)
	waitForFixedDispatchResult(t, atRunnerFence)
	// The group already established its snapshot. A committed heartbeat
	// makes the pending Runner fence write conflict on that snapshot.
	now := time.Now().UTC()
	if err := peer.RunnerHeartbeat(runner, nil, "", false, now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	release()
	for _, request := range group {
		outcome := waitForFixedDispatchResult(t, request.done)
		if outcome.err != nil || !outcome.result.created || outcome.result.run.ID != request.run.ID {
			t.Fatalf("retry did not create the original run: id=%q created=%t err=%v", outcome.result.run.ID, outcome.result.created, outcome.err)
		}
		spans := make(map[string]time.Duration)
		detailed := runstore.DispatchTimingDetails(request.ctx)
		outcome.publishTimings(func(stage string, elapsed time.Duration) { spans[stage] = elapsed }, detailed)
		conflict := spans["mongo_write_conflict_runner"]
		if outcome.retry <= 0 || detailed && conflict != outcome.retry || !detailed && conflict != 0 {
			t.Fatalf("unexpected attribution for detailed=%t: retry=%s spans=%v", detailed, outcome.retry, spans)
		}
		body, commit := spans["mongo_transaction_body"], spans["mongo_transaction_commit"]
		if detailed && (body <= 0 || commit <= 0 || body+commit > outcome.txn) ||
			!detailed && (body != 0 || commit != 0) {
			t.Fatalf("unexpected phase spans for detailed=%t: txn=%s spans=%v", detailed, outcome.txn, spans)
		}
		reserve, prepare, persist := spans["mongo_group_reservation"], spans["mongo_group_prepare"], spans["mongo_group_persist"]
		if detailed && (reserve <= 0 || prepare <= 0 || persist <= 0 || reserve+prepare+persist > body) ||
			!detailed && (reserve != 0 || prepare != 0 || persist != 0) {
			t.Fatalf("unexpected fixed group phases for detailed=%t: body=%s spans=%v", detailed, body, spans)
		}
		fence, clock, admission := spans["mongo_runner_fence"], spans["mongo_runner_clock"], spans["mongo_group_admission_read"]
		if detailed && (fence <= 0 || fence+clock+admission > body) ||
			!detailed && (fence != 0 || clock != 0 || admission != 0) {
			t.Fatalf("unexpected fixed dispatch authority phases for detailed=%t: body=%s spans=%v", detailed, body, spans)
		}
		if spans["mongo_write_conflict_bucket"] > 0 || spans["mongo_retry_runner"] > 0 {
			t.Fatalf("Runner write conflict was misattributed: %v", spans)
		}
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 2)
}

func TestMongoFixedDispatchEmptyPromotionDoesNotContendForBucket(t *testing.T) {
	var pause atomic.Bool
	atBucketFence, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, cmd *event.CommandStartedEvent) {
		if cmd.CommandName != "update" || cmd.Command.Lookup("update").StringValue() != admissionGates ||
			!pause.CompareAndSwap(true, false) {
			return
		}
		close(atBucketFence)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	const project, runner = "empty-sweep-project", "empty-sweep-runner"
	const owner int64 = 34
	f.project(t, project, owner)
	f.runner(t, runner, owner, 2)
	f.share(t, runner, owner, project)
	bucket := runstore.RunnerAdmissionBucketKey(runner)
	if err := f.runs.lockAdmissionBucket(f.ctx, bucket); err != nil {
		t.Fatal(err)
	}
	group := []*fixedDispatchRequest{
		testFixedDispatchRequest(f.ctx, project, "sweep-first", "sweep-first", runner, owner),
		testFixedDispatchRequest(runstore.WithDispatchTimingDetails(f.ctx), project, "sweep-second", "sweep-second", runner, owner),
	}
	pause.Store(true)
	go f.runs.executeFixedDispatchGroup(bucket, group)
	waitForFixedDispatchResult(t, atBucketFence)
	if promoted, err := f.runs.PromoteQueuedRun(f.ctx, bucket, FixedTargetSettings{}); err != nil || promoted != "" {
		t.Fatalf("concurrent sweep did not observe the empty queue: promoted=%q err=%v", promoted, err)
	}
	release()
	for _, request := range group {
		outcome := waitForFixedDispatchResult(t, request.done)
		if outcome.err != nil || !outcome.result.created || outcome.result.run.ID != request.run.ID || outcome.retry != 0 {
			t.Fatalf("empty sweep interfered with dispatch: id=%q created=%t retry=%s err=%v",
				outcome.result.run.ID, outcome.result.created, outcome.retry, outcome.err)
		}
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 2)
}

func TestMongoDispatchRetryDetailSeparatesNativeConflictFromOtherRetries(t *testing.T) {
	timing := &dispatchRetryTimings{}
	ctx := context.WithValue(t.Context(), dispatchRetryTimingsKey{}, timing)
	first := &mongo.CommandError{Code: 112, Labels: []string{"TransientTransactionError"}}
	if got := dispatchOperationError(ctx, dispatchRetryCommit, first); got != first {
		t.Fatal("diagnostics changed the returned error")
	}
	timing.identifyConflict(first)
	timing.recordAbandonedAttempt(3 * time.Millisecond)
	timing.identifyConflict(errWriteRace)
	timing.recordAbandonedAttempt(2 * time.Millisecond)
	dispatchOperationError(ctx, dispatchRetryInsert, errWriteRace)
	timing.identifyConflict(errWriteRace)
	timing.recordAbandonedAttempt(4 * time.Millisecond)
	spans := make(map[string]time.Duration)
	timing.publish(func(stage string, elapsed time.Duration) { spans[stage] = elapsed })
	if len(spans) != 3 || spans["mongo_write_conflict_commit"] != 3*time.Millisecond ||
		spans["mongo_retry_other"] != 2*time.Millisecond || spans["mongo_retry_insert"] != 4*time.Millisecond {
		t.Fatalf("wrong retry attribution: %v", spans)
	}
}
