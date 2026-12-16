// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"slices"
	"sync"
	"time"

	"agentflow/internal/domain"
)

const (
	mysqlDispatchMaxLanes   = 128
	mysqlDispatchMaxWaiters = 64
	mysqlDispatchBatchLimit = 32

	mysqlDispatchMaxRunSnapshotBytes = 32 << 10
	mysqlDispatchMaxRunNodes         = 64
	mysqlDispatchMaxRunEvents        = 16

	// Keep the snapshot and child-row budgets of sixteen maximum-sized
	// dispatches. Compact requests can use the remaining budget.
	mysqlDispatchBatchMaxSnapshotBytes = 512 << 10
	mysqlDispatchBatchMaxNodes         = 16 * mysqlDispatchMaxRunNodes
	mysqlDispatchBatchMaxEvents        = 16 * mysqlDispatchMaxRunEvents
)

type mysqlDispatchScope struct{ project, runner string }

type mysqlDispatchLanes struct {
	mu    sync.Mutex
	lanes map[mysqlDispatchScope]*mysqlDispatchLane
}

type mysqlDispatchLane struct {
	waiters []*mysqlDispatchRequest
}

type mysqlDispatchRequest struct {
	run           domain.Run
	entry         runDispatchRow
	snapshotBytes int
	timing        *sqlDispatchTiming
	queuedAt      time.Time
	done          chan mysqlDispatchOutcome
}

type mysqlDispatchOutcome struct {
	run     domain.Run
	created bool
	err     error
}

func (l *mysqlDispatchLanes) submit(scope mysqlDispatchScope, req *mysqlDispatchRequest, execute func(mysqlDispatchScope, []*mysqlDispatchRequest)) (mysqlDispatchOutcome, bool) {
	l.mu.Lock()
	lane := l.lanes[scope]
	if lane == nil {
		if len(l.lanes) >= mysqlDispatchMaxLanes {
			l.mu.Unlock()
			return mysqlDispatchOutcome{}, false
		}
		if l.lanes == nil {
			l.lanes = make(map[mysqlDispatchScope]*mysqlDispatchLane)
		}
		lane = &mysqlDispatchLane{}
		l.lanes[scope] = lane
		go l.flush(scope, lane, execute)
	}
	if len(lane.waiters) >= mysqlDispatchMaxWaiters {
		l.mu.Unlock()
		return mysqlDispatchOutcome{}, false
	}
	req.queuedAt = req.timing.start()
	lane.waiters = append(lane.waiters, req)
	l.mu.Unlock()

	// Preserve the SQL writer's transaction lifetime after the HTTP request
	// disconnects. The committed receipt is still available for reconciliation.
	return <-req.done, true
}

func (l *mysqlDispatchLanes) flush(scope mysqlDispatchScope, lane *mysqlDispatchLane, execute func(mysqlDispatchScope, []*mysqlDispatchRequest)) {
	for {
		l.mu.Lock()
		if len(lane.waiters) == 0 {
			delete(l.lanes, scope)
			l.mu.Unlock()
			return
		}
		group := lane.takeBatch()
		l.mu.Unlock()
		execute(scope, group)
	}
}

// takeBatch selects a FIFO prefix from a nonempty lane. Each eligible request
// fits the aggregate budgets on its own.
func (lane *mysqlDispatchLane) takeBatch() []*mysqlDispatchRequest {
	var count, snapshotBytes, nodes, events int
	for _, req := range lane.waiters[:min(len(lane.waiters), mysqlDispatchBatchLimit)] {
		snapshotBytes += req.snapshotBytes
		nodes += len(req.run.Nodes)
		events += len(req.run.Events)
		if snapshotBytes > mysqlDispatchBatchMaxSnapshotBytes || nodes > mysqlDispatchBatchMaxNodes || events > mysqlDispatchBatchMaxEvents {
			break
		}
		count++
	}
	group := slices.Clone(lane.waiters[:count])
	clear(lane.waiters[:count])
	lane.waiters = lane.waiters[count:]
	return group
}
