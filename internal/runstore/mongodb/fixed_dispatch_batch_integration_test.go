// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoFixedBatchAdmissionCombinesQueueAndHeldCount(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	if repo.fixedDispatchBulk == nil || !repo.fixedDispatchBulk.enabled.Load() {
		t.Skip("transactional bulk dispatch requires MongoDB 8.0")
	}
	for _, test := range []struct {
		name     string
		held     int
		queue    string
		wantHeld int64
	}{
		{name: "empty"},
		{name: "bounded-count", held: 3, queue: projectAutoQueuePrefix + "unshared", wantHeld: 2},
		{name: "private-queue", held: 3, queue: "runner:private-queue"},
		{name: "eligible-project-auto-queue", held: 3, queue: projectAutoQueuePrefix + "shared"},
	} {
		t.Run(test.name, func(t *testing.T) {
			bucket := "runner:" + test.name
			snapshots := repo.db.Collection(runSnapshots)
			for i := range test.held {
				if _, err := snapshots.InsertOne(ctx, runSnapshot{
					ID: fmt.Sprintf("%s-held-%d", test.name, i), AdmissionBucket: bucket, AdmissionState: "held",
				}); err != nil {
					t.Fatal(err)
				}
			}
			if test.queue != "" {
				queued := runSnapshot{ID: test.name + "-head", AdmissionBucket: test.queue, AdmissionState: "queued"}
				if validAutoQueueBucket(test.queue) {
					queued.QueueKind = domain.ExecutionPoolProjectAuto
				}
				if _, err := snapshots.InsertOne(ctx, queued); err != nil {
					t.Fatal(err)
				}
			}
			projects := []string{"shared"}
			got, err := transaction(ctx, repo.db.Client(), func(tx context.Context) (dispatchAdmissionSnapshot, error) {
				if err := repo.lockAdmissionBucket(tx, bucket); err != nil {
					return dispatchAdmissionSnapshot{}, err
				}
				return repo.readFixedBatchAdmission(tx, bucket, 2, projects)
			})
			if err != nil {
				t.Fatal(err)
			}
			wantQueued := test.queue == bucket || test.queue == projectAutoQueuePrefix+"shared"
			if !got.matches(bucket, 2, projects) || got.queued != wantQueued || got.held != test.wantHeld {
				t.Fatalf("combined admission read returned %+v, want queued=%t held=%d", got, wantQueued, test.wantHeld)
			}
			previous, err := repo.readDispatchAdmission(ctx, bucket, 2, projects)
			if err != nil || previous.queued != got.queued || previous.held != got.held {
				t.Fatalf("combined and original admission reads disagree: combined=%+v original=%+v error=%v", got, previous, err)
			}
		})
	}
}

func TestMongoFixedDispatchBatchCommitsBeforeAcknowledging(t *testing.T) {
	testMongoFixedDispatchBatchCommitsBeforeAcknowledging(t, 3)
}

func TestMongoFixedDispatchFullBatchCommitsBeforeAcknowledging(t *testing.T) {
	testMongoFixedDispatchBatchCommitsBeforeAcknowledging(t, fixedDispatchBulkLimit)
	t.Run("oversized_bulk_fallback", testMongoWideDispatchFallsBackInFIFOOrder)
}

func testMongoWideDispatchFallsBackInFIFOOrder(t *testing.T) {
	var armed atomic.Bool
	var bulks, aborts, commits atomic.Int32
	commandSizes := make(chan int, fixedDispatchBulkLimit)
	monitor := &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		if !armed.Load() {
			return
		}
		switch cmd.CommandName {
		case "insert":
			if cmd.Command.Lookup("insert").StringValue() == dispatchCommands {
				docs, err := cmd.Command.Lookup("documents").Array().Values()
				if err != nil {
					t.Errorf("decode command inserts: %v", err)
					return
				}
				commandSizes <- len(docs)
			}
		case "bulkWrite":
			bulks.Add(1)
		case "abortTransaction":
			aborts.Add(1)
		case "commitTransaction":
			commits.Add(1)
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	if f.runs.fixedDispatchBulk == nil {
		return // The unsupported lane is already bounded at eight before it dequeues.
	}
	// Seven operations per fixture dispatch. Use a smaller advertised limit
	// to exercise the legacy fallback with a small fixture payload.
	f.runs.fixedDispatchBulk.maxOperations = 7*fixedDispatchBatchLimit - 1
	const project, runner = "wide-fallback-project", "wide-fallback-runner"
	const owner int64 = 30
	f.project(t, project, owner)
	f.runner(t, runner, owner, 2)
	f.share(t, runner, owner, project)
	bucket := runstore.RunnerAdmissionBucketKey(runner)
	group := make([]*fixedDispatchRequest, 0, fixedDispatchBulkLimit)
	for i := range fixedDispatchBulkLimit {
		id := fmt.Sprintf("wide-fallback-%02d", i)
		group = append(group, testFixedDispatchRequest(f.ctx, project, id, id, runner, owner))
	}

	armed.Store(true)
	f.runs.executeFixedDispatchGroup(bucket, group)
	armed.Store(false)
	for i, request := range group {
		result := waitForFixedDispatchResult(t, request.done)
		state := "queued"
		if i < 2 {
			state = "held"
		}
		if result.err != nil || !result.result.created || result.result.run.ID != request.run.ID ||
			result.result.run.AdmissionState != state {
			t.Fatalf("fallback reordered or rejected member %d: id=%q state=%q created=%t err=%v",
				i, result.result.run.ID, result.result.run.AdmissionState, result.result.created, result.err)
		}
		replay, err := f.runs.RunForDispatch(project, request.entry.ID.Key, request.entry.Fingerprint)
		if err != nil || replay.ID != request.run.ID {
			t.Fatalf("fallback changed the durable replay for member %d: id=%q err=%v", i, replay.ID, err)
		}
	}
	legacyBatches := (len(group) + fixedDispatchBatchLimit - 1) / fixedDispatchBatchLimit
	if got := len(commandSizes); got != legacyBatches || aborts.Load() != 1 || bulks.Load() != 0 || commits.Load() != int32(legacyBatches) {
		t.Fatalf("expected one aborted wide attempt and %d legacy commits: insert commands=%d aborts=%d bulk=%d commits=%d",
			legacyBatches, got, aborts.Load(), bulks.Load(), commits.Load())
	}
	for start := 0; start < len(group); start += fixedDispatchBatchLimit {
		if got, want := <-commandSizes, min(fixedDispatchBatchLimit, len(group)-start); got != want {
			t.Fatalf("legacy fallback width = %d, want %d", got, want)
		}
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, fixedDispatchBulkLimit)
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchKeys), bson.D{}, fixedDispatchBulkLimit)
}

func testMongoFixedDispatchBatchCommitsBeforeAcknowledging(t *testing.T, batchSize int) {
	t.Helper()
	var enabled, firstBucket atomic.Bool
	var commits, queueReads, reservationReads, groupedReads, reservationGetMores atomic.Int32
	var runnerFences, runnerClockReads, bulkWrites, bulkInserts, admissionAggregates atomic.Int32
	var insertsMu sync.Mutex
	inserts := map[string][]int{}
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
		case cmd.CommandName == "bulkWrite":
			bulkWrites.Add(1)
			operations, err := cmd.Command.Lookup("ops").Array().Values()
			if err != nil {
				t.Errorf("decode bulk insert operations: %v", err)
				return
			}
			bulkInserts.Add(int32(len(operations)))
		case cmd.CommandName == "insert":
			collection := cmd.Command.Lookup("insert").StringValue()
			array, ok := cmd.Command.Lookup("documents").ArrayOK()
			if !ok {
				t.Errorf("insert command for %s is missing its documents", collection)
				return
			}
			documents, err := array.Values()
			if err != nil {
				t.Errorf("decode insert documents for %s: %v", collection, err)
				return
			}
			insertsMu.Lock()
			inserts[collection] = append(inserts[collection], len(documents))
			insertsMu.Unlock()
		case cmd.CommandName == "find" && cmd.Command.Lookup("find").StringValue() == dispatchCommands:
			reservationReads.Add(1)
			limit, _ := cmd.Command.Lookup("limit").AsInt64OK()
			if limit == 2*int64(batchSize) {
				groupedReads.Add(1)
			}
		case cmd.CommandName == "getMore" && cmd.Command.Lookup("collection").StringValue() == dispatchCommands:
			reservationGetMores.Add(1)
		case cmd.CommandName == "find" && cmd.Command.Lookup("find").StringValue() == runSnapshots:
			filter, _ := cmd.Command.Lookup("filter").DocumentOK()
			if _, combined := filter.Lookup("$or").ArrayOK(); combined {
				queueReads.Add(1)
			}
		case cmd.CommandName == "aggregate" && cmd.Command.Lookup("aggregate").StringValue() == admissionGates:
			admissionAggregates.Add(1)
		case cmd.CommandName == "findAndModify" && cmd.Command.Lookup("findAndModify").StringValue() == runnerRegistryEntries:
			runnerFences.Add(1)
		case cmd.CommandName == "find" && cmd.Command.Lookup("find").StringValue() == runnerRegistryEntries:
			projection, _ := cmd.Command.Lookup("projection").DocumentOK()
			if clock, _ := projection.Lookup("clock").StringValueOK(); clock == "$$NOW" {
				runnerClockReads.Add(1)
			}
		case cmd.CommandName == "update" && cmd.Command.Lookup("update").StringValue() == admissionGates && firstBucket.CompareAndSwap(false, true):
			close(leaderEntered)
			select {
			case <-allowLeader:
			case <-ctx.Done():
			}
		case cmd.CommandName == "commitTransaction" && commits.Add(1) == 2:
			concern, _ := cmd.Command.Lookup("writeConcern").DocumentOK()
			if w, _ := concern.Lookup("w").StringValueOK(); w != "majority" {
				t.Error("group did not request a majority commit")
			}
			close(groupCommit)
			select {
			case <-allowGroup:
			case <-ctx.Done():
			}
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	useBulk := f.runs.fixedDispatchBulk != nil && f.runs.fixedDispatchBulk.enabled.Load()
	batchSize = min(batchSize, f.runs.fixedDispatchLanes.batchLimit())
	const project, runner = "dispatch-batch-project", "dispatch-batch-runner"
	const owner int64 = 30
	f.project(t, project, owner)
	f.runner(t, runner, owner, 2)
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
	keys := make([]string, batchSize)
	responses := make([]<-chan response, 0, batchSize)
	for i := range keys {
		keys[i] = fmt.Sprintf("batch-%02d", i)
		ctx := f.ctx
		if i == 1 {
			ctx = cancelCtx
		}
		responses = append(responses, submit(ctx, keys[i]))
		waitForFixedDispatchWaiters(t, &f.runs.fixedDispatchLanes, bucket, i+1)
	}
	releaseLeader()
	if result := waitForFixedDispatchResult(t, leader); result.err != nil || !result.created || result.run.AdmissionState != "held" {
		t.Fatalf("fixture leader did not reserve its slot: %+v", result)
	}
	waitForFixedDispatchResult(t, groupCommit)
	expectedQueueReads, expectedAggregates := int32(2), int32(0)
	if useBulk {
		expectedQueueReads, expectedAggregates = 1, 1
	}
	if queueReads.Load() != expectedQueueReads || admissionAggregates.Load() != expectedAggregates {
		t.Fatalf("leader and new group should each read the combined queue once: find=%d aggregate=%d",
			queueReads.Load(), admissionAggregates.Load())
	}
	if reservationReads.Load() != 2 || groupedReads.Load() != 1 || reservationGetMores.Load() != 0 {
		t.Fatalf("leader and new group should each read dispatch reservations once: total=%d grouped=%d getMore=%d",
			reservationReads.Load(), groupedReads.Load(), reservationGetMores.Load())
	}
	if runnerFences.Load() != 2 || runnerClockReads.Load() != int32(batchSize-1) {
		t.Fatalf("leader and group should each fence the Runner once, with fresh clocks for the remaining members: fences=%d clocks=%d",
			runnerFences.Load(), runnerClockReads.Load())
	}
	if useBulk {
		if bulkWrites.Load() != 1 || bulkInserts.Load() != int32(7*batchSize) {
			t.Fatalf("expected one cross-collection group insert: commands=%d inserts=%d", bulkWrites.Load(), bulkInserts.Load())
		}
	} else if bulkWrites.Load() != 0 {
		t.Fatal("an unsupported primary received a bulkWrite command")
	}
	insertsMu.Lock()
	for collection, want := range map[string][]int{
		dispatchCommands: {1, batchSize},
		runSnapshots:     {1, batchSize},
		runEntries:       {4, 4 * batchSize},
		dispatchKeys:     {1, batchSize},
	} {
		if useBulk {
			want = want[:1] // Only the singleton leader uses collection inserts.
		}
		if got := inserts[collection]; !slices.Equal(got, want) {
			t.Errorf("%s insert document counts by command: got %v, want %v", collection, got, want)
		}
	}
	insertsMu.Unlock()
	last := fixtureDispatch(project, keys[batchSize-1])
	if _, err := peer.RunForDispatch(project, last.DispatchKey, last.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("a peer observed an admission before the group committed: %v", err)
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
		wantState := "queued"
		if i == 0 {
			wantState = "held"
		}
		if outcome.err != nil || !outcome.created || outcome.run.ID != keys[i] || outcome.run.AdmissionState != wantState || outcome.batch <= 0 {
			t.Fatalf("group did not durably acknowledge %q: %+v", keys[i], outcome)
		}
		replay, created, err := peer.CreateDispatchedRunContext(f.ctx,
			fixedTargetRun("peer-candidate", project, runner, owner), fixtureDispatch(project, keys[i]))
		if err != nil || created || !sameRun(replay, outcome.run) {
			t.Fatalf("independent client did not replay the committed original %q: run=%q created=%t err=%v", keys[i], replay.ID, created, err)
		}
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, int64(1+batchSize))
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchKeys), bson.D{}, int64(1+batchSize))
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "held"), 2)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "queued"), int64(batchSize-1))
	requireCount(t, f.ctx, f.runs.db.Collection(runEntries), bson.D{}, int64(4*(1+batchSize)))
}

func TestMongoFixedDispatchBatchSharesHeldClock(t *testing.T) {
	var clockReads, runnerChecks atomic.Int32
	monitor := &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		if cmd.CommandName == "bulkWrite" {
			ops, err := cmd.Command.Lookup("ops").Array().Values()
			if err != nil || len(ops) != 1+7*fixedDispatchBatchLimit {
				t.Errorf("guarded bulk operations: got %d, err=%v", len(ops), err)
				return
			}
			if _, ok := ops[0].Document().Lookup("update").Int32OK(); !ok {
				t.Error("the Runner check did not precede all bulk inserts")
				return
			}
			runnerChecks.Add(1)
			return
		}
		if cmd.CommandName != "find" || cmd.Command.Lookup("find").StringValue() != runnerRegistryEntries {
			return
		}
		projection, _ := cmd.Command.Lookup("projection").DocumentOK()
		if clock, _ := projection.Lookup("clock").StringValueOK(); clock == "$$NOW" {
			clockReads.Add(1)
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	const project, runner = "batch-clock-project", "batch-clock-runner"
	const owner int64 = 30
	f.project(t, project, owner)
	f.runner(t, runner, owner, fixedDispatchBatchLimit)
	f.share(t, runner, owner, project)
	expires := time.Now().Truncate(time.Millisecond).Add(time.Minute + time.Nanosecond)
	if _, err := f.runs.db.Collection(runnerRegistryEntries).UpdateOne(f.ctx, idFilter(runner),
		setFields(bson.D{{Key: "session_expires_at_ns", Value: expires.UnixNano()}})); err != nil {
		t.Fatal(err)
	}
	group := make([]*fixedDispatchRequest, 0, fixedDispatchBatchLimit)
	for i := range fixedDispatchBatchLimit {
		key := fmt.Sprintf("held-clock-%d", i)
		group = append(group, testFixedDispatchRequest(f.ctx, project, key, key, runner, owner))
	}
	results, err := dispatchTransaction(f.ctx, f.runs.db.Client(), func(ctx context.Context) ([]dispatchResult, error) {
		return f.runs.applyFixedDispatchGroup(ctx, group)
	})
	if err != nil || len(results) != len(group) {
		t.Fatalf("held batch: got %d outcomes, err=%v", len(results), err)
	}
	wantClocks, wantBulkChecks := int32(1), int32(0)
	if f.runs.fixedDispatchBulk != nil && f.runs.fixedDispatchBulk.enabled.Load() {
		wantClocks, wantBulkChecks = 0, 1
	}
	if clockReads.Load() != wantClocks || runnerChecks.Load() != wantBulkChecks {
		t.Fatalf("held group final Runner check: find=%d, bulk=%d; want find=%d, bulk=%d",
			clockReads.Load(), runnerChecks.Load(), wantClocks, wantBulkChecks)
	}
	for i, outcome := range results {
		if !outcome.created || outcome.run.ID != group[i].run.ID || outcome.run.AdmissionState != "held" {
			t.Fatalf("item %d did not preserve its original held Run: %+v", i, outcome)
		}
	}
	bucket := runstore.RunnerAdmissionBucketKey(runner)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(bucket, "held"), int64(len(group)))
}

func TestMongoFixedDispatchBatchRejectsRunnerExpiryAfterFence(t *testing.T) {
	t.Run("queued_member", func(t *testing.T) { testMongoFixedDispatchBatchRejectsRunnerExpiry(t, 1, false) })
	t.Run("held_batch_final_check", func(t *testing.T) { testMongoFixedDispatchBatchRejectsRunnerExpiry(t, 2, false) })
	t.Run("oversized_held_batch_final_check", func(t *testing.T) { testMongoFixedDispatchBatchRejectsRunnerExpiry(t, 2, true) })
}

func testMongoFixedDispatchBatchRejectsRunnerExpiry(t *testing.T, runLimit int, oversized bool) {
	t.Helper()
	var armed atomic.Bool
	var collectionInserts, bulkWrites, commits atomic.Int32
	var useBulkCheck bool
	finalCheck, proceed := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(proceed) })
	defer release()
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, cmd *event.CommandStartedEvent) {
		switch cmd.CommandName {
		case "insert":
			switch cmd.Command.Lookup("insert").StringValue() {
			case dispatchCommands, runSnapshots, runEntries, dispatchKeys:
				collectionInserts.Add(1)
			}
		case "bulkWrite":
			bulkWrites.Add(1)
		case "commitTransaction":
			commits.Add(1)
		}
		if !armed.Load() {
			return
		}
		if useBulkCheck {
			if cmd.CommandName != "bulkWrite" {
				return
			}
		} else {
			if cmd.CommandName != "find" || cmd.Command.Lookup("find").StringValue() != runnerRegistryEntries {
				return
			}
			projection, _ := cmd.Command.Lookup("projection").DocumentOK()
			if clock, _ := projection.Lookup("clock").StringValueOK(); clock != "$$NOW" {
				return
			}
		}
		if armed.CompareAndSwap(true, false) {
			close(finalCheck)
			select {
			case <-proceed:
			case <-ctx.Done():
			}
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	if oversized && f.runs.fixedDispatchBulk != nil {
		f.runs.fixedDispatchBulk.maxOperations = 1
	}
	useBulkCheck = runLimit > 1 && !oversized && f.runs.fixedDispatchBulk != nil && f.runs.fixedDispatchBulk.enabled.Load()
	const project, runner = "batch-expiry-project", "batch-expiry-runner"
	const owner int64 = 30
	f.project(t, project, owner)
	f.runner(t, runner, owner, runLimit)
	f.share(t, runner, owner, project)
	registry := f.runs.db.Collection(runnerRegistryEntries)
	readClock := func() time.Time {
		t.Helper()
		var clock struct {
			Now time.Time `bson:"clock"`
		}
		projection := bson.D{{Key: "_id", Value: 0}, {Key: "clock", Value: "$$NOW"}}
		if err := registry.FindOne(f.ctx, idFilter(runner), options.FindOne().SetProjection(projection)).Decode(&clock); err != nil {
			t.Fatal(err)
		}
		if clock.Now.IsZero() {
			t.Fatal("primary did not return its clock")
		}
		return clock.Now
	}
	expires := readClock().Add(3 * time.Second)
	if _, err := registry.UpdateOne(f.ctx, idFilter(runner), setFields(bson.D{{Key: "session_expires_at_ns", Value: expires.UnixNano()}})); err != nil {
		t.Fatal(err)
	}
	group := []*fixedDispatchRequest{
		testFixedDispatchRequest(f.ctx, project, "before-expiry", "before-expiry", runner, owner),
		testFixedDispatchRequest(f.ctx, project, "after-expiry", "after-expiry", runner, owner),
	}

	result := make(chan error, 1)
	commits.Store(0)
	armed.Store(true)
	go func() {
		_, err := dispatchTransaction(f.ctx, f.runs.db.Client(), func(ctx context.Context) ([]dispatchResult, error) {
			return f.runs.applyFixedDispatchGroup(ctx, group)
		})
		result <- err
	}()
	waitForFixedDispatchResult(t, finalCheck)
	deadline := time.Now().Add(5 * time.Second)
	for readClock().Before(expires) {
		if time.Now().After(deadline) {
			t.Fatal("primary clock never reached the Runner session expiry")
		}
		time.Sleep(10 * time.Millisecond)
	}
	release()
	err := waitForFixedDispatchResult(t, result)
	var rejected fixedDispatchGroupRejection
	if !errors.As(err, &rejected) || !errors.Is(rejected.error, runstore.ErrRunTargetUnavailable) {
		t.Fatalf("expected Runner expiry to abort the group before commit: %v", err)
	}
	wantBulks := int32(0)
	if useBulkCheck {
		wantBulks = 1
	}
	if bulkWrites.Load() != wantBulks || collectionInserts.Load() != 0 || commits.Load() != 0 {
		t.Fatalf("expiry used the wrong write path: bulk=%d (want %d), collection inserts=%d, commits=%d",
			bulkWrites.Load(), wantBulks, collectionInserts.Load(), commits.Load())
	}
	for _, collection := range []string{dispatchCommands, runSnapshots, runEntries, dispatchKeys, admissionGates} {
		requireCount(t, f.ctx, f.runs.db.Collection(collection), bson.D{}, 0)
	}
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

func TestMongoFixedDispatchBatchReservationPrecedence(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const project, runner = "reservation-precedence-project", "reservation-precedence-runner"
	const owner int64 = 30
	f.project(t, project, owner)
	f.runner(t, runner, owner, 1)
	f.share(t, runner, owner, project)

	original := f.create(t, "reservation-precedence-original", project, runner, owner, FixedTargetSettings{}, "running")
	other := f.create(t, "reservation-precedence-other", project, runner, owner, FixedTargetSettings{}, "queued")
	const sealedKey = "reservation-precedence-sealed"
	if _, err := f.runs.SealRunDispatch(project, sealedKey); !errors.Is(err, runstore.ErrRunDispatchSealed) {
		t.Fatalf("seed sealed key: %v", err)
	}

	replay := testFixedDispatchRequest(f.ctx, project, other.ID, original.ID, runner, owner)
	sealed := testFixedDispatchRequest(f.ctx, project, original.ID, sealedKey, runner, owner)
	group := []*fixedDispatchRequest{replay, sealed}
	if fixedDispatchGroupWidth(group, fixedDispatchBatchLimit) != len(group) {
		t.Fatal("fixture requests are incompatible with a real admission group")
	}
	// Both candidates collide with another command's run ID. The first
	// must replay its exact key and the second must honor its own tombstone.
	_, err := dispatchTransaction(f.ctx, f.runs.db.Client(), func(ctx context.Context) ([]dispatchResult, error) {
		return f.runs.applyFixedDispatchGroup(ctx, group)
	})
	var rejected fixedDispatchGroupRejection
	if !errors.As(err, &rejected) || !errors.Is(rejected.error, runstore.ErrRunDispatchSealed) {
		t.Fatalf("group did not reach and honor the tombstone after exact replay: %v", err)
	}
	f.runs.executeFixedDispatchGroup(runstore.RunnerAdmissionBucketKey(runner), group)
	if outcome := waitForFixedDispatchResult(t, replay.done); outcome.err != nil || outcome.result.created || outcome.result.run.ID != original.ID {
		t.Fatalf("exact key did not replay the original run: %+v", outcome)
	}
	if outcome := waitForFixedDispatchResult(t, sealed.done); !errors.Is(outcome.err, runstore.ErrRunDispatchSealed) || outcome.result.created {
		t.Fatalf("tombstone did not take precedence over the other key's run ID: %+v", outcome)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 3)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 2)
}

func TestMongoFixedDispatchBatchRefreshesStaleReservations(t *testing.T) {
	var armed, paused atomic.Bool
	var groupedReads atomic.Int64
	stale, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	monitor := &event.CommandMonitor{Started: func(ctx context.Context, cmd *event.CommandStartedEvent) {
		if !armed.Load() {
			return
		}
		collection, _ := cmd.Command.Lookup(cmd.CommandName).StringValueOK()
		switch {
		case cmd.CommandName == "find" && collection == dispatchCommands:
			limit, _ := cmd.Command.Lookup("limit").AsInt64OK()
			if limit == 4 {
				groupedReads.Add(1)
			}
		case cmd.CommandName == "update" && collection == admissionGates && paused.CompareAndSwap(false, true):
			// The reservation read initialized the group's snapshot. None of
			// its admission or authority writes has been sent yet.
			close(stale)
			select {
			case <-resume:
			case <-ctx.Done():
			}
		}
	}}
	f := newMongoFixedTargetFixture(t, monitor)
	const project, runner = "reservation-race-project", "reservation-race-runner"
	const peerProject, peerRunner = "reservation-peer-project", "reservation-peer-runner"
	const owner, peerOwner int64 = 30, 31
	f.project(t, project, owner)
	f.runner(t, runner, owner, 1)
	f.share(t, runner, owner, project)
	f.project(t, peerProject, peerOwner)
	f.runner(t, peerRunner, peerOwner, 1)
	f.share(t, peerRunner, peerOwner, peerProject)
	peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})

	first := testFixedDispatchRequest(f.ctx, project, "reservation-race-first", "reservation-race-first", runner, owner)
	collision := testFixedDispatchRequest(f.ctx, project, "reservation-race-collision", "reservation-race-rejected-key", runner, owner)
	group := []*fixedDispatchRequest{first, collision}
	if fixedDispatchGroupWidth(group, fixedDispatchBatchLimit) != len(group) {
		t.Fatal("fixture requests are incompatible with a real admission group")
	}
	armed.Store(true)
	go f.runs.executeFixedDispatchGroup(runstore.RunnerAdmissionBucketKey(runner), group)
	waitForFixedDispatchResult(t, stale)
	// Separate Runner and project fences let the peer reserve the global run
	// ID while the group's snapshot is stale.
	peerDispatch := fixtureDispatch(peerProject, "reservation-peer-key")
	if run, created, err := peer.CreateDispatchedRunContext(f.ctx, fixedTargetRun(collision.run.ID, peerProject, peerRunner, peerOwner), peerDispatch); err != nil || !created || run.ID != collision.run.ID {
		t.Fatalf("peer did not reserve the run ID: id=%q created=%t error=%v", run.ID, created, err)
	}
	release()
	if outcome := waitForFixedDispatchResult(t, first.done); outcome.err != nil || !outcome.result.created || outcome.result.run.ID != first.run.ID {
		t.Fatalf("retry stranded the group's valid member: %+v", outcome)
	}
	if outcome := waitForFixedDispatchResult(t, collision.done); !errors.Is(outcome.err, runstore.ErrRunIDAlreadyDispatched) || outcome.result.created {
		t.Fatalf("retry did not respect the peer reservation: %+v", outcome)
	}
	if groupedReads.Load() != 2 {
		t.Fatalf("expected one grouped reservation read in each of two attempts, got %d", groupedReads.Load())
	}
	if _, err := peer.RunForDispatch(project, collision.dispatch.DispatchKey, ""); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("rejected command remained visible: %v", err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 2)
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchKeys), bson.D{}, 2)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 2)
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
	var reservationReads, queueReads, heldCounts, projectFences, runnerFences atomic.Int64
	monitor := &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		if !armed.Load() {
			return
		}
		collection, _ := cmd.Command.Lookup(cmd.CommandName).StringValueOK()
		switch {
		case cmd.CommandName == "find" && collection == dispatchCommands:
			reservationReads.Add(1)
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
	if width := fixedDispatchGroupWidth(group, fixedDispatchBatchLimit); width != 3 {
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
	if reservationReads.Load() != 2 || queueReads.Load() != 2 || heldCounts.Load() != 2 || projectFences.Load() != 2 || runnerFences.Load() != 4 {
		t.Fatalf("each attempt should read reservations and occupancy, fence the project once, and fence both Runner creates: reservations=%d queue=%d held=%d project=%d Runner=%d",
			reservationReads.Load(), queueReads.Load(), heldCounts.Load(), projectFences.Load(), runnerFences.Load())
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
