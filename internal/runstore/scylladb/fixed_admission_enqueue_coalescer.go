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
	mu      sync.Mutex
	runners map[string]*fixedAdmissionEnqueueLane
	write   func(context.Context, string, []fixedAdmissionEnqueueEntry, *fixedAdmissionHead, fixedAdmissionEnqueueFill) []fixedAdmissionEnqueueResult
}

type fixedAdmissionEnqueueLane struct {
	pending []fixedAdmissionEnqueueWaiter
	ready   chan struct{}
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
	write func(context.Context, string, []fixedAdmissionEnqueueEntry, *fixedAdmissionHead, fixedAdmissionEnqueueFill) []fixedAdmissionEnqueueResult,
) *fixedAdmissionEnqueueCoalescer {
	return &fixedAdmissionEnqueueCoalescer{runners: make(map[string]*fixedAdmissionEnqueueLane), write: write}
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
		lane = &fixedAdmissionEnqueueLane{}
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
	if lane.ready != nil && len(lane.pending) == fixedAdmissionEnqueueBatchLimit {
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
	if len(lane.pending) < fixedAdmissionEnqueueBatchLimit && time.Now().Before(deadline) {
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
	count := min(fixedAdmissionEnqueueBatchLimit, len(lane.pending))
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
	firstBatch := true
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
		canFill := firstBatch && len(entries) < fixedAdmissionEnqueueBatchLimit
		firstBatch = false
		if timed {
			timings = &fixedAdmissionEnqueueTimings{}
			ctx = context.WithValue(ctx, fixedAdmissionEnqueueTimingKey{}, timings)
		}
		var fill fixedAdmissionEnqueueFill
		var headStarted time.Time
		var headElapsed time.Duration
		started := timings.start()
		if canFill {
			if started.IsZero() {
				started = time.Now()
			}
			fill = func(entries []fixedAdmissionEnqueueEntry, started time.Time, elapsed time.Duration) ([]fixedAdmissionEnqueueEntry, *fixedAdmissionEnqueueTimings) {
				headStarted, headElapsed = started, elapsed
				original := len(live)
				live, entries = c.fillRunnerBatch(lane, live, entries)
				// A late recipient may opt in even if the original prefix
				// was quiet. Continue timing the current write in that case.
				if timings == nil {
					for _, waiter := range live[original:] {
						if waiter.timed {
							timings = &fixedAdmissionEnqueueTimings{}
							break
						}
					}
				}
				return entries, timings
			}
		}
		results := c.write(ctx, runnerID, entries, &confirmedHead, fill)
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
				completion.wait = max(0, started.Sub(waiter.queued))
				completion.timings = timings
				if elapsed := waiter.queued.Sub(started); elapsed > 0 {
					// Time before this caller joined is outside its request.
					perCaller := *timings
					perCaller[fixedEnqueueBatchStage] -= elapsed
					perCaller[fixedEnqueueHeadStage] -= min(headElapsed, max(0, waiter.queued.Sub(headStarted)))
					completion.timings = &perCaller
				}
			}
			waiter.done <- completion
		}
	}
}

func (c *fixedAdmissionEnqueueCoalescer) fillRunnerBatch(lane *fixedAdmissionEnqueueLane,
	live []fixedAdmissionEnqueueWaiter, entries []fixedAdmissionEnqueueEntry,
) ([]fixedAdmissionEnqueueWaiter, []fixedAdmissionEnqueueEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	for count < len(lane.pending) && len(entries) < fixedAdmissionEnqueueBatchLimit {
		waiter := lane.pending[count]
		count++
		if waiter.ctx.Err() == nil {
			live = append(live, waiter)
			entries = append(entries, waiter.entry)
		}
	}
	clear(lane.pending[:count])
	lane.pending = lane.pending[count:]
	if len(lane.pending) == 0 {
		lane.pending = nil
	}
	return live, entries
}
