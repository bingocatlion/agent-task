// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestFixedAdmissionEnqueueCoalescerBatchesInArrivalOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runner = "batch-runner"
		started := time.Now()
		entered := make(chan []fixedAdmissionEnqueueEntry, 1)
		release := make(chan struct{})
		defer releaseEnqueueTestWrite(release)
		coalescer := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry, _ *fixedAdmissionHead, _ fixedAdmissionEnqueueFill) []fixedAdmissionEnqueueResult {
			entered <- entries
			<-release
			return enqueueTestReceipts(runnerID, entries)
		})
		entries := []fixedAdmissionEnqueueEntry{enqueueTestEntry(t, "first"), enqueueTestEntry(t, "second"), enqueueTestEntry(t, "third")}
		waiting := make([]<-chan fixedAdmissionEnqueueResult, 0, len(entries))
		for _, entry := range entries {
			waiting = append(waiting, startEnqueueTestCall(context.Background(), coalescer, runner, entry))
			synctest.Wait()
		}
		if got := <-entered; !slices.Equal(got, entries) || time.Since(started) != 0 {
			t.Fatalf("full batch did not flush immediately in arrival order: %v at %v", got, time.Since(started))
		}
		for _, result := range waiting {
			select {
			case got := <-result:
				t.Fatalf("result returned before the batch writer finished: %+v", got)
			default:
			}
		}
		releaseEnqueueTestWrite(release)
		want := enqueueTestReceipts(runner, entries)
		for index, result := range waiting {
			if got := <-result; got != want[index] {
				t.Fatalf("result %d = %+v, want %+v", index, got, want[index])
			}
		}
		synctest.Wait()
		if len(coalescer.runners) != 0 {
			t.Fatal("idle Runner lane was retained")
		}
	})
}

func TestFixedAdmissionEnqueueCoalescerFillsColdPrefixInArrivalOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runner = "cold-fill-runner"
		first := enqueueTestEntry(t, "cold-fill-first")
		skipped := enqueueTestEntry(t, "cold-fill-cancelled-before-joining")
		lateA := enqueueTestEntry(t, "cold-fill-late-a")
		lateB := enqueueTestEntry(t, "cold-fill-late-b")
		last := enqueueTestEntry(t, "cold-fill-next-batch")
		headEntered, releaseHead := make(chan struct{}), make(chan struct{})
		batches := make(chan []fixedAdmissionEnqueueEntry, 2)
		coalescer := newFixedAdmissionEnqueueCoalescer(func(ctx context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry,
			_ *fixedAdmissionHead, fill fixedAdmissionEnqueueFill,
		) []fixedAdmissionEnqueueResult {
			if fill != nil {
				if !slices.Equal(entries, []fixedAdmissionEnqueueEntry{first}) || ctx.Value(fixedAdmissionEnqueueTimingKey{}) != nil {
					t.Error("cold head did not begin with the quiet original prefix")
				}
				started := time.Now()
				close(headEntered)
				<-releaseHead
				elapsed := time.Since(started)
				var timings *fixedAdmissionEnqueueTimings
				entries, timings = fill(entries, started, elapsed)
				if timings == nil {
					t.Error("late timing request did not opt in")
				} else {
					timings[fixedEnqueueHeadStage] = elapsed
					timings[fixedEnqueueCASStage] = 4 * time.Millisecond
				}
				time.Sleep(4 * time.Millisecond)
			}
			batches <- entries
			return enqueueTestReceipts(runnerID, entries)
		})
		firstCtx, cancelFirst := context.WithCancel(context.Background())
		defer cancelFirst()
		original := startEnqueueTestCall(firstCtx, coalescer, runner, first)
		<-headEntered
		time.Sleep(2 * time.Millisecond)
		skippedCtx, cancelSkipped := context.WithCancel(context.Background())
		defer cancelSkipped()
		cancelled := startEnqueueTestCall(skippedCtx, coalescer, runner, skipped)
		synctest.Wait()
		cancelSkipped()
		if result := <-cancelled; !errors.Is(result.err, context.Canceled) {
			t.Fatalf("caller cancelled before join did not leave: %+v", result)
		}
		callTimed := func(entry fixedAdmissionEnqueueEntry) (<-chan fixedAdmissionEnqueueResult, map[string]time.Duration) {
			values := make(map[string]time.Duration)
			ctx := WithFixedAdmissionSubmitTiming(context.Background(), func(stage string, elapsed time.Duration) {
				values[stage] = elapsed
			})
			result := startEnqueueTestCall(WithFixedAdmissionSubmitDetails(ctx), coalescer, runner, entry)
			synctest.Wait()
			return result, values
		}
		time.Sleep(time.Millisecond)
		second, secondTimings := callTimed(lateA)
		time.Sleep(2 * time.Millisecond)
		third, thirdTimings := callTimed(lateB)
		remaining := startEnqueueTestCall(context.Background(), coalescer, runner, last)
		synctest.Wait()
		cancelFirst()
		if result := <-original; !errors.Is(result.err, context.Canceled) {
			t.Fatalf("caller cancelled after detaching did not leave: %+v", result)
		}
		time.Sleep(2 * time.Millisecond)
		close(releaseHead)
		if got := <-batches; !slices.Equal(got, []fixedAdmissionEnqueueEntry{first, lateA, lateB}) {
			t.Fatalf("cold fill changed the detached prefix or FIFO width: %v", got)
		}
		if got := <-batches; !slices.Equal(got, []fixedAdmissionEnqueueEntry{last}) {
			t.Fatalf("fourth live caller did not retain the next turn: %v", got)
		}
		for _, result := range []<-chan fixedAdmissionEnqueueResult{second, third, remaining} {
			if got := <-result; got.err != nil {
				t.Fatalf("filled lane lost a live caller: %+v", got)
			}
		}
		for i, timings := range []map[string]time.Duration{secondTimings, thirdTimings} {
			head := time.Duration(4-2*i) * time.Millisecond
			if timings["enqueue_wait"] != 0 || timings["enqueue_head"] != head || timings["enqueue_cas"] != 4*time.Millisecond || timings["enqueue_batch"] != head+4*time.Millisecond {
				t.Fatalf("late caller %d timing includes time before admission: %v", i, timings)
			}
		}
	})
}

func TestFixedAdmissionEnqueueCoalescerColdFailureDoesNotConsumeLateCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runner = "cold-failed-fill-runner"
		first := enqueueTestEntry(t, "cold-failed-first")
		late := enqueueTestEntry(t, "cold-failed-late")
		readErr := errors.New("cold head read failed")
		entered, release := make(chan struct{}), make(chan struct{})
		coalescer := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry,
			_ *fixedAdmissionHead, fill fixedAdmissionEnqueueFill,
		) []fixedAdmissionEnqueueResult {
			if fill != nil {
				close(entered)
				<-release
				return []fixedAdmissionEnqueueResult{{err: readErr}}
			}
			return enqueueTestReceipts(runnerID, entries)
		})
		original := startEnqueueTestCall(t.Context(), coalescer, runner, first)
		<-entered
		follower := startEnqueueTestCall(t.Context(), coalescer, runner, late)
		synctest.Wait()
		close(release)
		if got := <-original; !errors.Is(got.err, readErr) || got.ticket != (FixedAdmissionTicket{}) {
			t.Fatalf("failed head did not preserve the original error: %+v", got)
		}
		if got := <-follower; got.err != nil || got.ticket.RunID != late.runID {
			t.Fatalf("failed head consumed the late caller: %+v", got)
		}
	})
}

func TestFixedAdmissionEnqueueCoalescerDiscardsHeadWhenLaneDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runner = "batch-head-lane"
		observed := make(chan int64, 3)
		release := make(chan struct{})
		defer releaseEnqueueTestWrite(release)
		coalescer := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string,
			entries []fixedAdmissionEnqueueEntry, head *fixedAdmissionHead, _ fixedAdmissionEnqueueFill,
		) []fixedAdmissionEnqueueResult {
			observed <- head.version
			<-release
			head.version++
			return enqueueTestReceipts(runnerID, entries)
		})
		ctx := context.Background()
		first := startEnqueueTestCall(ctx, coalescer, runner, enqueueTestEntry(t, "head-first"))
		if got := <-observed; got != 0 {
			t.Fatalf("first batch got an existing head version %d", got)
		}
		second := startEnqueueTestCall(ctx, coalescer, runner, enqueueTestEntry(t, "head-second"))
		synctest.Wait()
		releaseEnqueueTestWrite(release)
		if got := <-observed; got != 1 {
			t.Fatalf("queued batch did not receive its lane's confirmed head: %d", got)
		}
		for _, result := range []<-chan fixedAdmissionEnqueueResult{first, second} {
			if got := <-result; got.err != nil {
				t.Fatal(got.err)
			}
		}
		synctest.Wait()
		third := startEnqueueTestCall(ctx, coalescer, runner, enqueueTestEntry(t, "head-next-lane"))
		if got := <-observed; got != 0 {
			t.Fatalf("new lane got the expired lane's head version %d", got)
		}
		if got := <-third; got.err != nil {
			t.Fatal(got.err)
		}
	})
}

func TestFixedAdmissionEnqueueCoalescerRunnersFlushIndependently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runnerA, runnerB = "batch-a", "batch-b"
		entered := make(chan string, 2)
		release := make(chan struct{})
		defer releaseEnqueueTestWrite(release)
		coalescer := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry, _ *fixedAdmissionHead, _ fixedAdmissionEnqueueFill) []fixedAdmissionEnqueueResult {
			entered <- runnerID
			if runnerID == runnerA {
				<-release
			}
			return enqueueTestReceipts(runnerID, entries)
		})
		started := time.Now()
		a := startEnqueueTestCall(context.Background(), coalescer, runnerA, enqueueTestEntry(t, "runner-a"))
		if got := <-entered; got != runnerA || time.Since(started) != fixedAdmissionEnqueueWindow {
			t.Fatalf("single entry did not flush within the collection window: %q at %v", got, time.Since(started))
		}
		b := startEnqueueTestCall(context.Background(), coalescer, runnerB, enqueueTestEntry(t, "runner-b"))
		if got := <-b; got.err != nil || got.ticket.RunnerID != runnerB {
			t.Fatalf("second Runner did not finish independently: %+v", got)
		}
		releaseEnqueueTestWrite(release)
		if got := <-a; got.err != nil || got.ticket.RunnerID != runnerA {
			t.Fatalf("first Runner received the wrong receipt: %+v", got)
		}
	})
}

func TestFixedAdmissionEnqueueCoalescerReportsPerCallerWaitAndSharedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runner = "timed-runner"
		untimed := enqueueTestEntry(t, "untimed")
		entered, release := make(chan struct{}), make(chan struct{})
		defer releaseEnqueueTestWrite(release)
		coalescer := newFixedAdmissionEnqueueCoalescer(func(ctx context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry, _ *fixedAdmissionHead, _ fixedAdmissionEnqueueFill) []fixedAdmissionEnqueueResult {
			timings, _ := ctx.Value(fixedAdmissionEnqueueTimingKey{}).(*fixedAdmissionEnqueueTimings)
			if entries[0] == untimed {
				if timings != nil {
					t.Error("untimed batch acquired a timing context")
				}
				close(entered)
				<-release
				return enqueueTestReceipts(runnerID, entries)
			}
			if timings == nil {
				t.Error("timed batch has no timing context")
				return enqueueTestReceipts(runnerID, entries)
			}
			timings[fixedEnqueueHeadStage] = 2 * time.Millisecond
			timings[fixedEnqueueCASStage] = 4 * time.Millisecond
			timings[fixedEnqueueConflictStage] = time.Millisecond
			timings[fixedEnqueueAmbiguousStage] = 2 * time.Millisecond
			time.Sleep(9 * time.Millisecond)
			return enqueueTestReceipts(runnerID, entries)
		})
		ctx := WithFixedAdmissionSubmitTiming(context.Background(), func(string, time.Duration) {
			t.Error("caller without detailed timing received a queue timing")
		})
		unobserved := startEnqueueTestCall(ctx, coalescer, runner, untimed)
		<-entered
		call := func(key string) (<-chan fixedAdmissionEnqueueResult, map[string]time.Duration) {
			values := make(map[string]time.Duration)
			ctx := WithFixedAdmissionSubmitTiming(context.Background(), func(stage string, elapsed time.Duration) {
				values[stage] += elapsed
			})
			return startEnqueueTestCall(WithFixedAdmissionSubmitDetails(ctx), coalescer, runner, enqueueTestEntry(t, key)), values
		}
		first, firstTimings := call("first")
		synctest.Wait()
		time.Sleep(2 * time.Millisecond)
		second, secondTimings := call("second")
		synctest.Wait()
		time.Sleep(2 * time.Millisecond)
		releaseEnqueueTestWrite(release)
		for _, result := range []<-chan fixedAdmissionEnqueueResult{unobserved, first, second} {
			if got := <-result; got.err != nil {
				t.Fatal(got.err)
			}
		}
		if firstTimings["enqueue_wait"] != 4*time.Millisecond || secondTimings["enqueue_wait"] != 2*time.Millisecond {
			t.Fatalf("queue waits = %v and %v", firstTimings["enqueue_wait"], secondTimings["enqueue_wait"])
		}
		for _, timings := range []map[string]time.Duration{firstTimings, secondTimings} {
			if timings["enqueue_batch"] != 9*time.Millisecond || timings["enqueue_head"] != 2*time.Millisecond ||
				timings["enqueue_cas"] != 4*time.Millisecond || timings["enqueue_reconcile"] != 3*time.Millisecond ||
				timings["enqueue_reconcile_conflict"] != time.Millisecond || timings["enqueue_reconcile_ambiguous"] != 2*time.Millisecond {
				t.Fatalf("shared timings = %v", timings)
			}
		}
	})
}

func TestFixedAdmissionEnqueueCoalescerCancellationKeepsSharedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runner = "batch-cancel"
		entered := make(chan context.Context, 1)
		release := make(chan struct{})
		defer releaseEnqueueTestWrite(release)
		coalescer := newFixedAdmissionEnqueueCoalescer(func(ctx context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry, _ *fixedAdmissionHead, _ fixedAdmissionEnqueueFill) []fixedAdmissionEnqueueResult {
			entered <- ctx
			<-release
			return enqueueTestReceipts(runnerID, entries)
		})
		ctx := WithFixedAdmissionSubmitTiming(context.Background(), func(string, time.Duration) {
			t.Error("cancelled caller received a timing callback")
		})
		ctx, cancel := context.WithCancel(WithFixedAdmissionSubmitDetails(ctx))
		defer cancel()
		first := startEnqueueTestCall(ctx, coalescer, runner, enqueueTestEntry(t, "cancelled"))
		synctest.Wait()
		keep := enqueueTestEntry(t, "kept")
		second := startEnqueueTestCall(context.Background(), coalescer, runner, keep)
		batchContext := <-entered
		cancel()
		if got := <-first; !errors.Is(got.err, context.Canceled) || got.ticket != (FixedAdmissionTicket{}) {
			t.Fatalf("cancelled caller received a receipt: %+v", got)
		}
		if batchContext.Err() != nil {
			t.Fatalf("caller cancelled shared batch: %v", batchContext.Err())
		}
		if deadline, ok := batchContext.Deadline(); !ok || time.Until(deadline) != commandTimeout {
			t.Fatalf("shared write deadline = %v, %v", deadline, ok)
		}
		releaseEnqueueTestWrite(release)
		if got := <-second; got.err != nil || got.ticket.RunID != keep.runID || got.ticket.Sequence != 2 {
			t.Fatalf("remaining caller received the wrong receipt: %+v", got)
		}
	})
}

func TestFixedAdmissionEnqueueCoalescerReturnsOnlyMatchingReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runner = "batch-receipts"
		coalescer := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry, _ *fixedAdmissionHead, _ fixedAdmissionEnqueueFill) []fixedAdmissionEnqueueResult {
			results := enqueueTestReceipts(runnerID, entries)
			results[0].ticket.OperationID = entries[1].op
			results[1].err = ErrFixedAdmissionCommitUnknown
			return results
		})
		first := startEnqueueTestCall(context.Background(), coalescer, runner, enqueueTestEntry(t, "mismatch"))
		synctest.Wait()
		second := startEnqueueTestCall(context.Background(), coalescer, runner, enqueueTestEntry(t, "commit-unknown"))
		synctest.Wait()
		last := enqueueTestEntry(t, "matched")
		third := startEnqueueTestCall(context.Background(), coalescer, runner, last)
		if got := <-first; !errors.Is(got.err, errFixedAdmissionCorrupt) || got.ticket != (FixedAdmissionTicket{}) {
			t.Fatalf("mismatched operation returned a receipt: %+v", got)
		}
		if got := <-second; !errors.Is(got.err, ErrFixedAdmissionCommitUnknown) || got.ticket != (FixedAdmissionTicket{}) {
			t.Fatalf("unconfirmed commit returned a receipt: %+v", got)
		}
		if got := <-third; got.err != nil || got.ticket.RunID != last.runID || got.ticket.OperationID != last.op {
			t.Fatalf("matched result received the wrong receipt: %+v", got)
		}
	})
}

func enqueueTestEntry(t *testing.T, key string) fixedAdmissionEnqueueEntry {
	t.Helper()
	runID := fixedAdmissionTestRun(t, key)
	return fixedAdmissionEnqueueEntry{runID: runID, op: admissionOperation(runID, 0, "enqueue")}
}

func startEnqueueTestCall(ctx context.Context, coalescer *fixedAdmissionEnqueueCoalescer, runnerID string,
	entry fixedAdmissionEnqueueEntry,
) <-chan fixedAdmissionEnqueueResult {
	result := make(chan fixedAdmissionEnqueueResult, 1)
	go func() {
		ticket, err := coalescer.enqueue(ctx, runnerID, entry)
		result <- fixedAdmissionEnqueueResult{ticket: ticket, err: err}
	}()
	return result
}

func enqueueTestReceipts(runnerID string, entries []fixedAdmissionEnqueueEntry) []fixedAdmissionEnqueueResult {
	results := make([]fixedAdmissionEnqueueResult, 0, len(entries))
	for index, entry := range entries {
		results = append(results, fixedAdmissionEnqueueResult{ticket: FixedAdmissionTicket{RunnerID: runnerID, RunID: entry.runID,
			Sequence: int64(index + 1), State: FixedAdmissionQueued, Epoch: 1, Version: 1, OperationID: entry.op}})
	}
	return results
}

func releaseEnqueueTestWrite(release chan struct{}) {
	select {
	case <-release:
	default:
		close(release)
	}
}
