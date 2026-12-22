// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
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
