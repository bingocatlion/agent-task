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
}

type dispatchRetryTimingsKey struct{}

type dispatchRetryTimings struct {
	failedOp      dispatchRetryOperation
	conflict      bool
	retries       [len(dispatchRetryNames)]time.Duration
	conflicts     [len(dispatchRetryNames)]time.Duration
	body          time.Duration
	commit        time.Duration
	commitRetry   time.Duration
	groupReserve  time.Duration
	groupPrepare  time.Duration
	groupPersist  time.Duration
	runnerFence   time.Duration
	runnerClock   time.Duration
	admissionRead time.Duration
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
	if t.body > 0 {
		observe("mongo_transaction_body", t.body)
	}
	if t.commit > 0 {
		observe("mongo_transaction_commit", t.commit)
	}
	if t.groupReserve > 0 {
		observe("mongo_group_reservation", t.groupReserve)
	}
	if t.groupPrepare > 0 {
		observe("mongo_group_prepare", t.groupPrepare)
	}
	if t.groupPersist > 0 {
		observe("mongo_group_persist", t.groupPersist)
	}
	if t.runnerFence > 0 {
		observe("mongo_runner_fence", t.runnerFence)
	}
	if t.runnerClock > 0 {
		observe("mongo_runner_clock", t.runnerClock)
	}
	if t.admissionRead > 0 {
		observe("mongo_group_admission_read", t.admissionRead)
	}
	if t.commitRetry > 0 {
		observe("mongo_commit_result_retry", t.commitRetry)
	}
}
