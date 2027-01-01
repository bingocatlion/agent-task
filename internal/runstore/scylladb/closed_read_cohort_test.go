// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func waitForClosedReadSignal[V any](t *testing.T, ready <-chan V) V {
	t.Helper()
	select {
	case signal := <-ready:
		return signal
	case <-time.After(5 * time.Second):
		t.Fatal("closed read cohort did not advance")
		var zero V
		return zero
	}
}

func TestClosedReadCohortLateJoinStartsOwnRead(t *testing.T) {
	cohort := closedReadCohort[int, int64]{window: time.Hour}
	var reads, version atomic.Int64
	version.Store(1)
	started, release := make(chan int64, 2), make(chan struct{})
	read := func(ctx context.Context, key int) (int64, error) {
		observed := version.Load()
		attempt := reads.Add(1)
		started <- attempt
		if attempt == 1 {
			select {
			case <-release:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return observed, nil
	}
	ctx := t.Context()
	first := cohort.join(ctx, 9, read)
	alias := cohort.join(ctx, 9, read)
	if alias != first {
		t.Fatal("callers admitted before the read did not share a cohort")
	}
	first.ready <- struct{}{}
	if attempt := waitForClosedReadSignal(t, started); attempt != 1 {
		t.Fatalf("started unexpected read %d", attempt)
	}

	version.Store(2)
	late := cohort.join(ctx, 9, read)
	if late == first {
		t.Fatal("late caller joined a read already in progress")
	}
	late.ready <- struct{}{}
	if attempt := waitForClosedReadSignal(t, started); attempt != 2 {
		t.Fatalf("started unexpected read %d", attempt)
	}
	close(release)

	if got, err := cohort.await(ctx, 9, first); err != nil || got != 1 {
		t.Fatalf("first cohort got %d, %v", got, err)
	}
	if got, err := cohort.await(ctx, 9, alias); err != nil || got != 1 {
		t.Fatalf("pre-read alias got %d, %v", got, err)
	}
	if got, err := cohort.await(ctx, 9, late); err != nil || got != 2 {
		t.Fatalf("late cohort got %d, %v", got, err)
	}
	version.Store(3)
	after := cohort.join(ctx, 9, read)
	if after == first || after == late {
		t.Fatal("request after both reads got a retained result")
	}
	after.ready <- struct{}{}
	if got, err := cohort.await(ctx, 9, after); err != nil || got != 3 || reads.Load() != 3 {
		t.Fatalf("later request got %d, %v after %d reads", got, err, reads.Load())
	}
}

func TestClosedReadCohortCancellationIsIndependent(t *testing.T) {
	cohort := closedReadCohort[string, int]{window: time.Hour}
	started := make(chan context.Context, 1)
	read := func(ctx context.Context, _ string) (int, error) {
		started <- ctx
		<-ctx.Done()
		return 0, ctx.Err()
	}
	leader, stopLeader := context.WithCancel(t.Context())
	defer stopLeader()
	follower, stopFollower := context.WithCancel(t.Context())
	defer stopFollower()
	batch := cohort.join(leader, "account", read)
	if other := cohort.join(follower, "account", read); other != batch {
		t.Fatal("follower did not join the open cohort")
	}
	batch.ready <- struct{}{}
	database := waitForClosedReadSignal(t, started)
	stopLeader()
	if _, err := cohort.await(leader, "account", batch); !errors.Is(err, context.Canceled) {
		t.Fatalf("leader cancellation returned %v", err)
	}
	if err := database.Err(); err != nil {
		t.Fatalf("leader cancellation stopped the follower's read: %v", err)
	}
	stopFollower()
	if _, err := cohort.await(follower, "account", batch); !errors.Is(err, context.Canceled) {
		t.Fatalf("follower cancellation returned %v", err)
	}
	waitForClosedReadSignal(t, database.Done())
	waitForClosedReadSignal(t, batch.done)
}

func TestClosedReadCohortSkipsCancelledGroupBeforeDispatch(t *testing.T) {
	cohort := closedReadCohort[string, int]{window: time.Hour}
	var reads atomic.Int64
	read := func(context.Context, string) (int, error) {
		reads.Add(1)
		return 1, nil
	}
	ctx, stop := context.WithCancel(t.Context())
	batch := cohort.join(ctx, "account", read)
	stop()
	if _, err := cohort.await(ctx, "account", batch); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled caller got %v", err)
	}
	waitForClosedReadSignal(t, batch.done)
	if reads.Load() != 0 || cohort.active != 0 || len(cohort.pending) != 0 {
		t.Fatalf("cancelled cohort ran a read or retained state: reads=%d active=%d pending=%d", reads.Load(), cohort.active, len(cohort.pending))
	}
}

func TestClosedReadCohortOverloadUsesDirectRead(t *testing.T) {
	cohort := closedReadCohort[int, int]{window: time.Hour, active: closedReadMaxCohorts}
	ctx := t.Context()
	got, err := cohort.Do(ctx, 5, func(readCtx context.Context, key int) (int, error) {
		if readCtx != ctx {
			t.Fatal("direct fallback did not retain the caller context")
		}
		return key, nil
	})
	if err != nil || got != 5 || len(cohort.pending) != 0 {
		t.Fatalf("direct fallback gave %d, %v and %d pending cohorts", got, err, len(cohort.pending))
	}
}

func TestClosedReadCohortSerialReadIsFreshAndIndependentKeysProceed(t *testing.T) {
	cohort := closedReadCohort[string, int64]{serializePerKey: true, window: time.Hour}
	var version atomic.Int64
	version.Store(1)
	started := make(chan int64, 2)
	releaseFirst := make(chan struct{})
	read := func(ctx context.Context, key string) (int64, error) {
		if key == "other" {
			return 10, nil
		}
		observed := version.Load()
		started <- observed
		if observed == 1 {
			select {
			case <-releaseFirst:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return observed, nil
	}
	ctx := t.Context()
	first := cohort.join(ctx, "shared", read)
	first.ready <- struct{}{}
	if got := waitForClosedReadSignal(t, started); got != 1 {
		t.Fatalf("first read observed version %d", got)
	}
	version.Store(2)
	second := cohort.join(ctx, "shared", read)
	if second == first {
		t.Fatal("later caller joined the in-flight read")
	}
	second.ready <- struct{}{}
	other := cohort.join(ctx, "other", read)
	other.ready <- struct{}{}
	waitForClosedReadSignal(t, other.done)
	if got, err := cohort.await(ctx, "other", other); err != nil || got != 10 {
		t.Fatalf("independent key got %d, %v", got, err)
	}
	select {
	case got := <-started:
		t.Fatalf("same-key read started before its predecessor finished: version %d", got)
	case <-time.After(20 * time.Millisecond):
	}
	if alsoSecond := cohort.join(ctx, "shared", read); alsoSecond != second {
		t.Fatal("queued batch sealed while its predecessor still ran")
	}
	close(releaseFirst)
	if got := waitForClosedReadSignal(t, started); got != 2 {
		t.Fatalf("second read observed version %d", got)
	}
	if got, err := cohort.await(ctx, "shared", first); err != nil || got != 1 {
		t.Fatalf("first caller got %d, %v", got, err)
	}
	for range 2 {
		if got, err := cohort.await(ctx, "shared", second); err != nil || got != 2 {
			t.Fatalf("queued caller got %d, %v", got, err)
		}
	}
}

func TestClosedReadCohortBoundedOverlapStartsFreshAndWakesOnEitherCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cohort := closedReadCohort[string, int]{
			serializePerKey: true, maxConcurrentPerKey: 2, window: time.Hour,
		}
		started := make(chan int, 3)
		release := [3]chan struct{}{make(chan struct{}), make(chan struct{}), make(chan struct{})}

		ctx := t.Context()
		join := func(id int) *closedReadBatch[int] {
			return cohort.join(ctx, "runner", func(readCtx context.Context, _ string) (int, error) {
				started <- id
				select {
				case <-release[id-1]:
					return id, nil
				case <-readCtx.Done():
					return 0, readCtx.Err()
				}
			})
		}

		first := join(1)
		first.ready <- struct{}{}
		if id := <-started; id != 1 {
			t.Fatalf("first physical read = %d", id)
		}
		second := join(2)
		if second == first {
			t.Fatal("the next caller joined an in-flight read")
		}
		second.ready <- struct{}{}
		if id := <-started; id != 2 {
			t.Fatalf("second physical read = %d", id)
		}
		third := join(3)
		third.ready <- struct{}{}
		synctest.Wait()
		select {
		case id := <-started:
			t.Fatalf("physical read %d started beyond the limit", id)
		default:
		}
		if joined := join(3); joined != third {
			t.Fatal("the waiting cohort sealed before a slot became available")
		}

		close(release[1])
		if id := <-started; id != 3 {
			t.Fatalf("the third read did not start after the second completed: %d", id)
		}
		close(release[2])
		close(release[0])
		for i, batch := range []*closedReadBatch[int]{first, second, third, third} {
			want := min(i+1, 3)
			if value, err := cohort.await(ctx, "runner", batch); err != nil || value != want {
				t.Fatalf("caller %d received %d, %v, want %d", i, value, err, want)
			}
		}
		synctest.Wait()
		if cohort.active != 0 || len(cohort.running) != 0 {
			t.Fatal("finished cohorts retained key state")
		}
	})
}

func TestClosedReadCohortSerialCancellationKeepsPhysicalPredecessor(t *testing.T) {
	cohort := closedReadCohort[string, int]{serializePerKey: true, window: time.Hour}
	firstStarted, firstCancelled, releaseFirst := make(chan struct{}), make(chan struct{}), make(chan struct{}, 1)
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	first := cohort.join(firstCtx, "key", func(ctx context.Context, _ string) (int, error) {
		close(firstStarted)
		<-ctx.Done()
		close(firstCancelled)
		<-releaseFirst
		return 0, ctx.Err()
	})
	defer close(releaseFirst)
	first.ready <- struct{}{}
	waitForClosedReadSignal(t, firstStarted)

	queuedCtx, cancelQueued := context.WithCancel(t.Context())
	defer cancelQueued()
	var cancelledReads atomic.Int64
	queued := cohort.join(queuedCtx, "key", func(context.Context, string) (int, error) {
		cancelledReads.Add(1)
		return 1, nil
	})
	queued.ready <- struct{}{}
	cancelQueued()
	if _, err := cohort.await(queuedCtx, "key", queued); !errors.Is(err, context.Canceled) {
		t.Fatalf("queued cancellation returned %v", err)
	}
	waitForClosedReadSignal(t, queued.done)
	if cancelledReads.Load() != 0 || first.ctx.Err() != nil {
		t.Fatal("queued cancellation dispatched a read or cancelled its predecessor")
	}

	cancelFirst()
	if _, err := cohort.await(firstCtx, "key", first); !errors.Is(err, context.Canceled) {
		t.Fatalf("first caller cancellation returned %v", err)
	}
	waitForClosedReadSignal(t, firstCancelled)
	ctx := t.Context()
	lastStarted := make(chan struct{})
	last := cohort.join(ctx, "key", func(context.Context, string) (int, error) {
		close(lastStarted)
		return 2, nil
	})
	last.ready <- struct{}{}
	select {
	case <-lastStarted:
		t.Fatal("cancelling a read allowed premature dispatch of its successor")
	case <-time.After(20 * time.Millisecond):
	}
	// Let the cancelled physical read finish before validating its successor.
	releaseFirst <- struct{}{}
	waitForClosedReadSignal(t, last.done)
	if got, err := cohort.await(ctx, "key", last); err != nil || got != 2 {
		t.Fatalf("replacement read got %d, %v", got, err)
	}
}

func TestClosedReadCohortSerialCapacityUsesDirectReadForOverflow(t *testing.T) {
	cohort := closedReadCohort[int, int]{serializePerKey: true, window: time.Hour}
	ctx := t.Context()
	firstStarted, releaseFirst := make(chan struct{}), make(chan struct{}, 1)
	defer close(releaseFirst)
	first := cohort.join(ctx, 7, func(context.Context, int) (int, error) {
		close(firstStarted)
		<-releaseFirst
		return 10, nil
	})
	first.ready <- struct{}{}
	waitForClosedReadSignal(t, firstStarted)
	read := func(context.Context, int) (int, error) { return 11, nil }
	queued := cohort.join(ctx, 7, read)
	for range closedReadSerialMaxRecipients - 1 {
		if joined := cohort.join(ctx, 7, read); joined != queued {
			t.Fatal("serial read rejected a caller below its recipient limit")
		}
	}
	got, err := cohort.Do(ctx, 7, func(readCtx context.Context, key int) (int, error) {
		if ctx != readCtx || key != 7 {
			t.Fatal("overflow read lost the caller context or key")
		}
		return 12, nil
	})
	if err != nil || got != 12 {
		t.Fatalf("overflow caller got %d, %v", got, err)
	}
	releaseFirst <- struct{}{}
	if got, err := cohort.await(ctx, 7, queued); err != nil || got != 11 {
		t.Fatalf("full serial cohort got %d, %v", got, err)
	}
}

func TestFixedAdmissionRunnerReadAttributesWaitToCaller(t *testing.T) {
	read := fixedAdmissionRunnerReadTiming{started: time.Now().Add(-20 * time.Millisecond), cql: 5 * time.Millisecond}
	ctx := t.Context()
	var early, late fixedAdmissionTargetTimings
	early.recordRunnerRead(ctx, fixedTargetOpeningWaitStage, read.started.Add(-3*time.Millisecond), read)
	late.recordRunnerRead(ctx, fixedTargetOpeningWaitStage, read.started.Add(-time.Millisecond), read)
	if early[fixedTargetOpeningWaitStage] != 3*time.Millisecond || late[fixedTargetOpeningWaitStage] != time.Millisecond ||
		early[fixedTargetOpeningCQLStage] != read.cql || late[fixedTargetOpeningCQLStage] != read.cql ||
		early[fixedTargetOpeningOverheadStage] <= 0 || late[fixedTargetOpeningOverheadStage] <= 0 {
		t.Fatalf("incorrect timing attribution for a shared physical read: early=%v late=%v", early, late)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	var discarded fixedAdmissionTargetTimings
	discarded.recordRunnerRead(cancelled, fixedTargetOpeningWaitStage, read.started, read)
	discarded.recordRunnerRead(ctx, fixedTargetClosingWaitStage, read.started, fixedAdmissionRunnerReadTiming{})
	if discarded != (fixedAdmissionTargetTimings{}) {
		t.Fatalf("cancelled or undispatched read contributed timing: %v", discarded)
	}
}

func TestFixedAdmissionRunnerReadContextUsesOnlyLiveOptIn(t *testing.T) {
	type requestValue struct{}
	shared, stopShared := context.WithTimeout(t.Context(), time.Minute)
	defer stopShared()
	request, stopRequest := context.WithCancel(context.WithValue(t.Context(), requestValue{}, "request-only"))
	defer stopRequest()
	optedIn := WithFixedAdmissionSubmitDetails(request)

	read := fixedAdmissionRunnerReadContext(shared, []context.Context{t.Context(), optedIn})
	deadline, ok := read.Deadline()
	want, _ := shared.Deadline()
	if !fixedAdmissionSubmitDetails(read) || !ok || deadline != want || read.Value(requestValue{}) != nil {
		t.Fatal("opted-in follower did not preserve the shared read context")
	}
	stopRequest()
	if read.Err() != nil {
		t.Fatalf("opting in attached request cancellation to the shared read: %v", read.Err())
	}
	quiet := fixedAdmissionRunnerReadContext(shared, []context.Context{t.Context(), optedIn})
	if quiet != shared || startFixedAdmissionRunnerRead(quiet).started != (time.Time{}) {
		t.Fatal("quiet or cancelled requests activated physical timing")
	}
}
