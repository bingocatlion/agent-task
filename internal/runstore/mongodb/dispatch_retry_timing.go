// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

type dispatchRetryOperation uint8

const (
	dispatchRetryOther dispatchRetryOperation = iota
	dispatchRetryReservation
	dispatchRetryBucket
	dispatchRetryProject
	dispatchRetryRunner
	dispatchRetryWorkflow
	dispatchRetryAdmission
	dispatchRetryInsert
	dispatchRetryCommit
	dispatchRetryBulkEncode
	dispatchPhaseRunnerFence
	dispatchPhaseRunnerClock
)

var dispatchRetryNames = [...]string{
	dispatchRetryOther:       "other",
	dispatchRetryReservation: "reservation",
	dispatchRetryBucket:      "bucket",
	dispatchRetryProject:     "project",
	dispatchRetryRunner:      "runner",
	dispatchRetryWorkflow:    "workflow",
	dispatchRetryAdmission:   "admission",
	dispatchRetryInsert:      "insert",
	dispatchRetryCommit:      "commit",
	dispatchRetryBulkEncode:  "bulk_encode",
	dispatchPhaseRunnerFence: "runner_fence",
	dispatchPhaseRunnerClock: "runner_clock",
}

type dispatchRetryTimingsKey struct{}

type dispatchRetryTimings struct {
	failedOp    dispatchRetryOperation
	conflict    bool
	retries     [len(dispatchRetryNames)]time.Duration
	conflicts   [len(dispatchRetryNames)]time.Duration
	phases      [len(dispatchRetryNames)]time.Duration
	commitRetry time.Duration
}

type dispatchPhase struct {
	timing  *dispatchRetryTimings
	started time.Time
}

func startDispatchPhase(ctx context.Context) dispatchPhase {
	if timing := dispatchRetryTiming(ctx); timing != nil {
		return dispatchPhase{timing: timing, started: time.Now()}
	}
	return dispatchPhase{}
}

func (phase dispatchPhase) end(op dispatchRetryOperation) {
	if phase.timing != nil {
		phase.timing.phases[op] += time.Since(phase.started)
	}
}

func dispatchRetryTiming(ctx context.Context) *dispatchRetryTimings {
	timing, _ := ctx.Value(dispatchRetryTimingsKey{}).(*dispatchRetryTimings)
	return timing
}

func dispatchOperationError(ctx context.Context, op dispatchRetryOperation, err error) error {
	if err != nil {
		if timing := dispatchRetryTiming(ctx); timing != nil {
			timing.failedOp = op
		}
	}
	return err
}

func (t *dispatchRetryTimings) identifyConflict(err error) {
	var serverError mongo.ServerError
	t.conflict = errors.As(err, &serverError) && serverError.HasErrorCode(112) // WriteConflict
}

func (t *dispatchRetryTimings) recordAbandonedAttempt(elapsed time.Duration) {
	if t.conflict {
		t.conflicts[t.failedOp] += elapsed
	} else {
		t.retries[t.failedOp] += elapsed
	}
	t.failedOp, t.conflict = dispatchRetryOther, false
	// Abandoned work is already represented in the retry timings.
	clear(t.phases[:])
}

// Only publish phases from the successful transaction attempt. A phase is
// the serial wall time for its database calls, including driver overhead.
func (t *dispatchRetryTimings) publishPhases(observe func(string, time.Duration)) {
	for i, elapsed := range t.phases {
		if elapsed > 0 {
			observe("mongo_phase_"+dispatchRetryNames[i], elapsed)
		}
	}
}

func (t *dispatchRetryTimings) publish(observe func(string, time.Duration)) {
	for i, name := range dispatchRetryNames {
		if elapsed := t.retries[i]; elapsed > 0 {
			observe("mongo_retry_"+name, elapsed)
		}
		if elapsed := t.conflicts[i]; elapsed > 0 {
			observe("mongo_write_conflict_"+name, elapsed)
		}
	}
	if t.commitRetry > 0 {
		observe("mongo_commit_result_retry", t.commitRetry)
	}
}
