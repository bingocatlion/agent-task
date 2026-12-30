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
	fixedDispatchMaxLanes   = 128
	fixedDispatchMaxWaiters = 64
	// Share one majority commit across more of the compatible FIFO prefix.
	fixedDispatchBatchLimit = 8
)

// MongoDB's bucket, project and Runner fences still arbitrate across clients.
// A lane limits and orders the contenders from a single repository instance.
type fixedDispatchLanes struct {
	mu    sync.Mutex
	lanes map[string]*fixedDispatchLane
}

type fixedDispatchLane struct {
	waiters []*fixedDispatchRequest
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
func (g *fixedDispatchLanes) submit(bucket string, request *fixedDispatchRequest,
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
		g.lanes[bucket] = lane
		go g.flush(bucket, lane, execute)
	}
	if len(lane.waiters) >= fixedDispatchMaxWaiters {
		g.mu.Unlock()
		return fixedDispatchOutcome{}, false
	}
	lane.waiters = append(lane.waiters, request)
	g.mu.Unlock()

	select {
	case result := <-request.done:
		return result, true
	case <-request.ctx.Done():
		g.mu.Lock()
		index := slices.Index(lane.waiters, request)
		if index >= 0 {
			lane.waiters = slices.Delete(lane.waiters, index, index+1)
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

func (g *fixedDispatchLanes) flush(bucket string, lane *fixedDispatchLane, execute func(string, []*fixedDispatchRequest)) {
	for {
		group := g.next(bucket, lane)
		if len(group) == 0 {
			return
		}
		execute(bucket, group)
	}
}

func (g *fixedDispatchLanes) next(bucket string, lane *fixedDispatchLane) []*fixedDispatchRequest {
	g.mu.Lock()
	defer g.mu.Unlock()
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
	width := fixedDispatchGroupWidth(lane.waiters)
	group := slices.Clone(lane.waiters[:width])
	clear(lane.waiters[:width])
	lane.waiters = lane.waiters[width:]
	return group
}

func fixedDispatchGroupWidth(waiters []*fixedDispatchRequest) int {
	first := waiters[0]
	if !first.batchable {
		return 1
	}
	width := 1
	for width < min(fixedDispatchBatchLimit, len(waiters)) {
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
