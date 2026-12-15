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
		coalescer := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry) []fixedAdmissionEnqueueResult {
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

func TestFixedAdmissionEnqueueCoalescerRunnersFlushIndependently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runnerA, runnerB = "batch-a", "batch-b"
		entered := make(chan string, 2)
		release := make(chan struct{})
		defer releaseEnqueueTestWrite(release)
		coalescer := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry) []fixedAdmissionEnqueueResult {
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

func TestFixedAdmissionEnqueueCoalescerCancellationKeepsSharedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const runner = "batch-cancel"
		entered := make(chan context.Context, 1)
		release := make(chan struct{})
		defer releaseEnqueueTestWrite(release)
		coalescer := newFixedAdmissionEnqueueCoalescer(func(ctx context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry) []fixedAdmissionEnqueueResult {
			entered <- ctx
			<-release
			return enqueueTestReceipts(runnerID, entries)
		})
		ctx, cancel := context.WithCancel(context.Background())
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
		coalescer := newFixedAdmissionEnqueueCoalescer(func(_ context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry) []fixedAdmissionEnqueueResult {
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
