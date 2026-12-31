// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/gocql/gocql"
)

const (
	fixedAdmissionEnqueueWindow           = time.Millisecond
	fixedAdmissionEnqueueMaxActiveRunners = 256
	fixedAdmissionEnqueueMaxPending       = 128
)

var errFixedAdmissionEnqueueBusy = errors.New("ScyllaDB fixed admission enqueue backlog is full")

// fixedAdmissionEnqueueCoalescer batches submissions after their run commands
// are durable. The Runner partition still assigns the authoritative FIFO order.
type fixedAdmissionEnqueueCoalescer struct {
	batchLimit int
	mu         sync.Mutex
	runners    map[string]*fixedAdmissionEnqueueLane
	coldHeads  map[string]*fixedAdmissionColdHead
	write      func(context.Context, string, []fixedAdmissionEnqueueEntry, *fixedAdmissionHead) []fixedAdmissionEnqueueResult
}

type fixedAdmissionEnqueueLane struct {
	pending []fixedAdmissionEnqueueWaiter
	ready   chan struct{}
	cold    *fixedAdmissionColdHead
}

type fixedAdmissionColdHeadKey struct{}

type fixedAdmissionColdHead struct {
	ready  chan struct{}
	cancel context.CancelFunc
	head   fixedAdmissionHead
	err    error
}

type fixedAdmissionEnqueueWaiter struct {
	ctx    context.Context
	entry  fixedAdmissionEnqueueEntry
	queued time.Time
	timed  bool
	done   chan fixedAdmissionEnqueueCompletion
}

type fixedAdmissionEnqueueCompletion struct {
	fixedAdmissionEnqueueResult
	wait    time.Duration
	timings *fixedAdmissionEnqueueTimings
}

func newFixedAdmissionEnqueueCoalescer(
	write func(context.Context, string, []fixedAdmissionEnqueueEntry, *fixedAdmissionHead) []fixedAdmissionEnqueueResult,
) *fixedAdmissionEnqueueCoalescer {
	return &fixedAdmissionEnqueueCoalescer{batchLimit: fixedAdmissionEnqueueBatchLimit, runners: make(map[string]*fixedAdmissionEnqueueLane), write: write}
}

// prepareColdHead overlaps one read-only queue proposal with command creation.
// The caller must release an unused read. Only the next actual lane can take
// ownership; the read never allocates a FIFO position or a lane by itself.
func (c *fixedAdmissionEnqueueCoalescer) prepareColdHead(ctx context.Context, runnerID string,
	read func(context.Context, string) (fixedAdmissionHead, error),
) func() {
	if ctx.Err() != nil {
		return nil
	}
	c.mu.Lock()
	if c.runners[runnerID] != nil || c.coldHeads[runnerID] != nil || len(c.coldHeads) >= fixedAdmissionEnqueueMaxActiveRunners {
		c.mu.Unlock()
		return nil
	}
	readCtx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	cold := &fixedAdmissionColdHead{ready: make(chan struct{}), cancel: cancel}
	if c.coldHeads == nil {
		c.coldHeads = make(map[string]*fixedAdmissionColdHead)
	}
	c.coldHeads[runnerID] = cold
	c.mu.Unlock()
	go func() {
		defer close(cold.ready)
		defer cancel()
		cold.head, cold.err = read(readCtx, runnerID)
	}()
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.coldHeads[runnerID] == cold {
			delete(c.coldHeads, runnerID)
			cancel()
		}
	}
}

func (c *fixedAdmissionEnqueueCoalescer) enqueue(ctx context.Context, runnerID string, entry fixedAdmissionEnqueueEntry) (FixedAdmissionTicket, error) {
	if err := ctx.Err(); err != nil {
		return FixedAdmissionTicket{}, err
	}
	if !validFixedAdmissionScope(runnerID, entry.runID) || entry.op == (gocql.UUID{}) {
		return FixedAdmissionTicket{}, errFixedAdmissionInvalid
	}
	var observe func(string, time.Duration)
	if fixedAdmissionSubmitDetails(ctx) {
		observe = fixedAdmissionSubmitObserver(ctx)
	}
	done := make(chan fixedAdmissionEnqueueCompletion, 1)
	c.mu.Lock()
	lane := c.runners[runnerID]
	if lane == nil {
		if len(c.runners) == fixedAdmissionEnqueueMaxActiveRunners {
			c.mu.Unlock()
			return FixedAdmissionTicket{}, errFixedAdmissionEnqueueBusy
		}
		lane = &fixedAdmissionEnqueueLane{cold: c.coldHeads[runnerID]}
		delete(c.coldHeads, runnerID)
		c.runners[runnerID] = lane
		go c.flushRunner(runnerID, lane)
	}
	if len(lane.pending) == fixedAdmissionEnqueueMaxPending {
		c.mu.Unlock()
		return FixedAdmissionTicket{}, errFixedAdmissionEnqueueBusy
	}
	lane.pending = append(lane.pending, fixedAdmissionEnqueueWaiter{
		ctx: ctx, entry: entry, queued: time.Now(), timed: observe != nil, done: done,
	})
	if lane.ready != nil && len(lane.pending) == c.batchLimit {
		close(lane.ready)
		lane.ready = nil
	}
	c.mu.Unlock()

	select {
	case result := <-done:
		// Report on the request goroutine. A shared write can outlive a
		// request that has already stopped waiting for it.
		if result.timings != nil {
			result.timings.report(observe, result.wait)
		}
		return result.ticket, result.err
	case <-ctx.Done():
		return FixedAdmissionTicket{}, ctx.Err()
	}
}

func (c *fixedAdmissionEnqueueCoalescer) nextBatch(runnerID string, lane *fixedAdmissionEnqueueLane) []fixedAdmissionEnqueueWaiter {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(lane.pending) == 0 {
		delete(c.runners, runnerID)
		return nil
	}
	deadline := lane.pending[0].queued.Add(fixedAdmissionEnqueueWindow)
	if len(lane.pending) < c.batchLimit && time.Now().Before(deadline) {
		ready := make(chan struct{})
		lane.ready = ready
		c.mu.Unlock()
		timer := time.NewTimer(time.Until(deadline))
		select {
		case <-ready:
		case <-timer.C:
		}
		timer.Stop()
		c.mu.Lock()
		lane.ready = nil
	}
	count := min(c.batchLimit, len(lane.pending))
	// Detach the batch prefix so appending to the lane cannot overwrite it.
	batch := lane.pending[:count:count]
	lane.pending = lane.pending[count:]
	if len(lane.pending) == 0 {
		lane.pending = nil
	}
	return batch
}

func (c *fixedAdmissionEnqueueCoalescer) flushRunner(runnerID string, lane *fixedAdmissionEnqueueLane) {
	var confirmedHead fixedAdmissionHead
	defer func() {
		if lane.cold != nil {
			lane.cold.cancel()
		}
	}()
	for {
		batch := c.nextBatch(runnerID, lane)
		if len(batch) == 0 {
			return
		}
		// A caller can stop waiting independently. Unsent commands can be
		// recovered by the Worker. A shared in-flight write has its own deadline.
		live := batch[:0]
		entries := make([]fixedAdmissionEnqueueEntry, 0, len(batch))
		timed := false
		for _, waiter := range batch {
			if waiter.ctx.Err() == nil {
				live = append(live, waiter)
				entries = append(entries, waiter.entry)
				timed = timed || waiter.timed
			}
		}
		if len(entries) == 0 {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
		var timings *fixedAdmissionEnqueueTimings
		if timed {
			timings = &fixedAdmissionEnqueueTimings{}
			ctx = context.WithValue(ctx, fixedAdmissionEnqueueTimingKey{}, timings)
		}
		started := timings.start()
		if cold := lane.cold; cold != nil {
			select {
			case <-cold.ready:
				if cold.err == nil {
					ctx = context.WithValue(ctx, fixedAdmissionColdHeadKey{}, cold.head)
				}
			case <-ctx.Done():
			}
			timings.record(fixedEnqueueHeadStage, started)
			cold.cancel()
			lane.cold = nil
		}
		results := c.write(ctx, runnerID, entries, &confirmedHead)
		timings.record(fixedEnqueueBatchStage, started)
		cancel()
		for index, waiter := range live {
			result := fixedAdmissionEnqueueResult{err: errFixedAdmissionCorrupt}
			if len(results) == len(live) {
				result = results[index]
				if result.err == nil && (!verifyRunTicket(result.ticket, FixedAdmissionQueued) || result.ticket.RunnerID != runnerID ||
					result.ticket.RunID != waiter.entry.runID || result.ticket.OperationID != waiter.entry.op) {
					result.err = errFixedAdmissionCorrupt
				}
			}
			if result.err != nil {
				result.ticket = FixedAdmissionTicket{}
			}
			completion := fixedAdmissionEnqueueCompletion{fixedAdmissionEnqueueResult: result}
			if waiter.timed {
				completion.wait = started.Sub(waiter.queued)
				completion.timings = timings
			}
			waiter.done <- completion
		}
	}
}
