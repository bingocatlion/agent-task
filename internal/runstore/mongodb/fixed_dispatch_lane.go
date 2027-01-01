// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"slices"
	"sync"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

const (
	fixedDispatchMaxLanes       = 128
	fixedDispatchMaxWaiters     = 64
	fixedDispatchStartupWindow  = 2500 * time.Microsecond
	fixedDispatchBurstWindow    = 5500 * time.Microsecond
	fixedDispatchMaxBurstWindow = 9500 * time.Microsecond
	fixedDispatchSustainedMin   = 4
	fixedDispatchBatchLimit     = 8
	fixedDispatchBulkLimit      = 24
)

// MongoDB's bucket, project and Runner fences still arbitrate across clients.
// A lane limits and orders the contenders from a single repository instance.
type fixedDispatchLanes struct {
	mu    sync.Mutex
	lanes map[string]*fixedDispatchLane
	bulk  *fixedDispatchBulkSupport
}

func (g *fixedDispatchLanes) batchLimit() int {
	if g.bulk != nil && g.bulk.enabled.Load() {
		return fixedDispatchBulkLimit
	}
	return fixedDispatchBatchLimit
}

type fixedDispatchLane struct {
	waiters        []*fixedDispatchRequest
	startupUntil   time.Time
	startupReady   chan struct{}
	startupMinimum int
}

// Release the one-shot startup latch under the lane table mutex.
func (l *fixedDispatchLane) finishStartup() {
	if l.startupReady != nil {
		close(l.startupReady)
		l.startupReady = nil
	}
}

type fixedDispatchRequest struct {
	ctx       context.Context
	run       domain.Run
	dispatch  runstore.Dispatch
	entry     dispatchCommand
	settings  FixedTargetSettings
	batchable bool
	queuedAt  time.Time
	done      chan fixedDispatchOutcome
}

type fixedDispatchOutcome struct {
	result                  dispatchResult
	err                     error
	wait, batch, txn, retry time.Duration
	details                 map[string]time.Duration
}

// submit returns false at the local bounds, so overload still goes through
// the original transaction. FIFO applies to callers admitted into the lane.
func (g *fixedDispatchLanes) submit(bucket string, request *fixedDispatchRequest, startupWindow time.Duration,
	execute func(string, []*fixedDispatchRequest),
) (fixedDispatchOutcome, bool) {
	g.mu.Lock()
	if err := request.ctx.Err(); err != nil {
		g.mu.Unlock()
		return fixedDispatchOutcome{err: err}, true
	}
	lane := g.lanes[bucket]
	if lane == nil {
		if len(g.lanes) >= fixedDispatchMaxLanes {
			g.mu.Unlock()
			return fixedDispatchOutcome{}, false
		}
		if g.lanes == nil {
			g.lanes = make(map[string]*fixedDispatchLane)
		}
		lane = &fixedDispatchLane{}
		if startupWindow > 0 && request.batchable {
			until := request.queuedAt.Add(startupWindow)
			deadline, hasDeadline := request.ctx.Deadline()
			if time.Now().Before(until) && (!hasDeadline || deadline.After(until)) {
				lane.startupUntil = until
				lane.startupReady = make(chan struct{})
			}
		}
		g.lanes[bucket] = lane
		go g.flush(bucket, lane, lane.startupReady, request.queuedAt.Add(fixedDispatchBurstWindow), execute)
	}
	if len(lane.waiters) >= fixedDispatchMaxWaiters {
		g.mu.Unlock()
		return fixedDispatchOutcome{}, false
	}
	lane.waiters = append(lane.waiters, request)
	if lane.startupReady != nil {
		limit := g.batchLimit()
		width := fixedDispatchGroupWidth(lane.waiters, limit)
		deadline, hasDeadline := request.ctx.Deadline()
		if width == limit || width < len(lane.waiters) ||
			(hasDeadline && !deadline.After(lane.startupUntil)) {
			lane.finishStartup()
		}
	}
	g.mu.Unlock()

	select {
	case result := <-request.done:
		return result, true
	case <-request.ctx.Done():
		g.mu.Lock()
		index := slices.Index(lane.waiters, request)
		if index >= 0 {
			lane.waiters = slices.Delete(lane.waiters, index, index+1)
			if len(lane.waiters) == 0 || len(lane.waiters) < lane.startupMinimum {
				lane.finishStartup()
			}
		}
		g.mu.Unlock()
		if index >= 0 {
			return fixedDispatchOutcome{err: request.ctx.Err(), wait: time.Since(request.queuedAt)}, true
		}
		// An admitted group has its own bounded lifetime. Await its outcome
		// before giving the caller back ownership of its request payload.
		return <-request.done, true
	}
}

func (g *fixedDispatchLanes) flush(bucket string, lane *fixedDispatchLane, startupReady <-chan struct{}, burstUntil time.Time,
	execute func(string, []*fixedDispatchRequest),
) {
	// Only an idle lane gets a collection window. Once its first group is
	// ready, the existing FIFO drain runs without waiting for another batch.
	if startupReady != nil {
		g.waitStartup(lane, startupReady, burstUntil)
	}
	for {
		group := g.next(bucket, lane)
		if len(group) == 0 {
			return
		}
		execute(bucket, group)
	}
}

func (g *fixedDispatchLanes) waitStartup(lane *fixedDispatchLane, ready <-chan struct{}, burstUntil time.Time) {
	baseUntil := lane.startupUntil
	maxUntil := burstUntil.Add(fixedDispatchMaxBurstWindow - fixedDispatchBurstWindow)
	timer := time.NewTimer(time.Until(baseUntil))
	defer timer.Stop()
	for {
		select {
		case <-ready:
			return
		case <-timer.C:
		}
		g.mu.Lock()
		until, minimum := burstUntil, 2
		if lane.startupMinimum != 0 {
			until = lane.sustainedBurstDeadline(baseUntil, maxUntil)
			minimum = fixedDispatchSustainedMin
			if len(lane.waiters) >= fixedDispatchBatchLimit {
				minimum = fixedDispatchBatchLimit
			}
		}
		extended := lane.extendStartup(until, g.batchLimit(), minimum)
		g.mu.Unlock()
		if !extended {
			return
		}
		timer.Reset(time.Until(until))
	}
}

// Two requests arriving after the base window can show that a burst is still
// active. A prefix smaller than a legacy batch also needs their arrival times
// to differ. The hard cutoff stays anchored to the first request.
func (l *fixedDispatchLane) sustainedBurstDeadline(baseUntil, maxUntil time.Time) time.Time {
	var latest, firstLate time.Time
	var arrivals int
	var staggered bool
	for _, waiter := range l.waiters {
		if waiter.queuedAt.After(baseUntil) {
			if arrivals == 0 {
				firstLate = waiter.queuedAt
			}
			staggered = staggered || !waiter.queuedAt.Equal(firstLate)
			arrivals++
			if waiter.queuedAt.After(latest) {
				latest = waiter.queuedAt
			}
		}
	}
	if arrivals < 2 || len(l.waiters) < fixedDispatchBatchLimit && !staggered {
		return time.Time{}
	}
	until := latest.Add(fixedDispatchBurstWindow)
	if maxUntil.Before(until) {
		return maxUntil
	}
	return until
}

// Hold the lane table mutex while checking waiters and deadlines.
func (l *fixedDispatchLane) extendStartup(until time.Time, limit, minimum int) bool {
	if l.startupReady == nil || limit <= fixedDispatchBatchLimit ||
		len(l.waiters) < minimum || len(l.waiters) >= limit ||
		!until.After(l.startupUntil) || !until.After(time.Now()) ||
		fixedDispatchGroupWidth(l.waiters, limit) != len(l.waiters) {
		return false
	}
	for _, waiter := range l.waiters {
		deadline, hasDeadline := waiter.ctx.Deadline()
		if waiter.ctx.Err() != nil || hasDeadline && !deadline.After(until) {
			return false
		}
	}
	l.startupUntil = until
	l.startupMinimum = minimum
	return true
}

func (g *fixedDispatchLanes) next(bucket string, lane *fixedDispatchLane) []*fixedDispatchRequest {
	g.mu.Lock()
	defer g.mu.Unlock()
	lane.finishStartup()
	lane.waiters = slices.DeleteFunc(lane.waiters, func(request *fixedDispatchRequest) bool {
		if err := request.ctx.Err(); err != nil {
			request.done <- fixedDispatchOutcome{err: err, wait: time.Since(request.queuedAt)}
			return true
		}
		return false
	})
	if len(lane.waiters) == 0 {
		delete(g.lanes, bucket)
		return nil
	}
	width := fixedDispatchGroupWidth(lane.waiters, g.batchLimit())
	group := slices.Clone(lane.waiters[:width])
	clear(lane.waiters[:width])
	lane.waiters = lane.waiters[width:]
	return group
}

func fixedDispatchGroupWidth(waiters []*fixedDispatchRequest, limit int) int {
	first := waiters[0]
	if !first.batchable {
		return 1
	}
	width := 1
	for width < min(limit, len(waiters)) {
		next := waiters[width]
		if !next.batchable || next.entry.ID.ProjectID != first.entry.ID.ProjectID ||
			next.run.ExecutionContext.ResponsibleUserID != first.run.ExecutionContext.ResponsibleUserID ||
			next.run.ExecutionContext.ExecutionRunnerID != first.run.ExecutionContext.ExecutionRunnerID ||
			next.settings.PlatformRunLimit != first.settings.PlatformRunLimit ||
			!slices.Equal(next.settings.PlatformRunnerIDs, first.settings.PlatformRunnerIDs) {
			break
		}
		if slices.ContainsFunc(waiters[:width], func(earlier *fixedDispatchRequest) bool {
			return earlier.entry.ID == next.entry.ID || earlier.entry.RunID == next.entry.RunID
		}) {
			break
		}
		width++
	}
	return width
}
