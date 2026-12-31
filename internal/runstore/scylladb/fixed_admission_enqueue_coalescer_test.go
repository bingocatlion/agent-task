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
		coalescer := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry, _ *fixedAdmissionHead) []fixedAdmissionEnqueueResult {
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

func TestFixedAdmissionEnqueueCoalescerDiscardsHeadWhenLaneDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runner = "batch-head-lane"
		observed := make(chan int64, 3)
		release := make(chan struct{})
		defer releaseEnqueueTestWrite(release)
		coalescer := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string,
			entries []fixedAdmissionEnqueueEntry, head *fixedAdmissionHead,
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

func TestFixedAdmissionEnqueueCoalescerPreparesOnlyOneIdleHead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runner = "prepared-idle-runner"
		readCtx := make(chan context.Context, 1)
		readDone := make(chan struct{})
		read := func(ctx context.Context, _ string) (fixedAdmissionHead, error) {
			readCtx <- ctx
			<-ctx.Done()
			close(readDone)
			return fixedAdmissionHead{}, ctx.Err()
		}
		entered := make(chan struct{})
		release := make(chan struct{})
		c := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry, _ *fixedAdmissionHead) []fixedAdmissionEnqueueResult {
			close(entered)
			<-release
			return enqueueTestReceipts(runnerID, entries)
		})
		stop := c.prepareColdHead(t.Context(), runner, read)
		if stop == nil {
			t.Fatal("idle lane did not prepare a head")
		}
		prepared := <-readCtx
		if c.prepareColdHead(t.Context(), runner, read) != nil || prepared.Err() != nil {
			t.Fatal("concurrent preparation started another read")
		}
		stop()
		<-readDone
		if !errors.Is(prepared.Err(), context.Canceled) {
			t.Fatal("abandoned command did not cancel its head read")
		}
		entry := startEnqueueTestCall(t.Context(), c, runner, enqueueTestEntry(t, "prepared-idle"))
		<-entered
		if c.prepareColdHead(t.Context(), runner, read) != nil {
			t.Fatal("active lane started a cold read")
		}
		close(release)
		if result := <-entry; result.err != nil {
			t.Fatal(result.err)
		}
	})
}

func TestFixedAdmissionEnqueueCoalescerAdoptsPreparedHeadOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runner = "prepared-adopted-runner"
		ready, release := make(chan context.Context, 1), make(chan struct{})
		observed := make(chan bool, 1)
		c := newFixedAdmissionEnqueueCoalescer(func(ctx context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry, _ *fixedAdmissionHead) []fixedAdmissionEnqueueResult {
			proposal, ok := ctx.Value(fixedAdmissionColdHeadKey{}).(fixedAdmissionHead)
			observed <- ok && proposal == (fixedAdmissionHead{})
			return enqueueTestReceipts(runnerID, entries)
		})
		stop := c.prepareColdHead(t.Context(), runner, func(ctx context.Context, _ string) (fixedAdmissionHead, error) {
			ready <- ctx
			<-release
			return fixedAdmissionHead{}, ctx.Err()
		})
		prepared := <-ready
		entry := startEnqueueTestCall(t.Context(), c, runner, enqueueTestEntry(t, "prepared-adopted"))
		synctest.Wait()
		stop()
		if prepared.Err() != nil {
			t.Fatal("original owner canceled the read after a durable lane adopted it")
		}
		close(release)
		if got := <-entry; got.err != nil || !<-observed {
			t.Fatalf("adopting lane did not get the proven absence: %+v", got)
		}
		synctest.Wait()
		later := startEnqueueTestCall(t.Context(), c, runner, enqueueTestEntry(t, "prepared-adopted-later"))
		if got := <-later; got.err != nil || <-observed {
			t.Fatalf("a later lane inherited the consumed proof: %+v", got)
		}
	})
}

func TestFixedAdmissionEnqueueCoalescerRunnersFlushIndependently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runnerA, runnerB = "batch-a", "batch-b"
		entered := make(chan string, 2)
		release := make(chan struct{})
		defer releaseEnqueueTestWrite(release)
		coalescer := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry, _ *fixedAdmissionHead) []fixedAdmissionEnqueueResult {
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
		coalescer := newFixedAdmissionEnqueueCoalescer(func(ctx context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry, _ *fixedAdmissionHead) []fixedAdmissionEnqueueResult {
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
		coalescer := newFixedAdmissionEnqueueCoalescer(func(ctx context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry, _ *fixedAdmissionHead) []fixedAdmissionEnqueueResult {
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
		coalescer := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry, _ *fixedAdmissionHead) []fixedAdmissionEnqueueResult {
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
