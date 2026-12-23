// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

func (outcome *fixedDispatchOutcome) record(stage string, elapsed time.Duration) {
	switch stage {
	case "mongo_transaction":
		outcome.txn += elapsed
	case "mongo_retry":
		outcome.retry += elapsed
	}
}

func (outcome fixedDispatchOutcome) publishTimings(observe func(string, time.Duration)) {
	observe("mongo_admission_wait", outcome.wait)
	if outcome.batch > 0 {
		observe("mongo_admission_batch", outcome.batch)
	}
	if outcome.txn > 0 {
		observe("mongo_transaction", outcome.txn)
	}
	if outcome.retry > 0 {
		observe("mongo_retry", outcome.retry)
	}
}

// A typed domain rejection can only be produced inside the transaction body,
// before any commit is attempted. Commit and transport errors have no such
// marker, so an uncertain group is never restarted as individual writes.
type fixedDispatchGroupRejection struct{ error }

func rejectedFixedDispatch(err error) bool {
	return errors.Is(err, runstore.ErrRunDispatchForbidden) || errors.Is(err, runstore.ErrRunTargetDenied) ||
		errors.Is(err, runstore.ErrRunTargetUnavailable) || errors.Is(err, runstore.ErrRunDispatchConflict) ||
		errors.Is(err, runstore.ErrRunDispatchDeleted) || errors.Is(err, runstore.ErrRunDispatchSealed) ||
		errors.Is(err, runstore.ErrRunIDAlreadyDispatched)
}

func (r *RunsRepo) executeFixedDispatchGroup(_ string, group []*fixedDispatchRequest) {
	started := time.Now()
	if len(group) == 1 {
		request := group[0]
		outcome := fixedDispatchOutcome{wait: started.Sub(request.queuedAt)}
		outcome.result, outcome.err = r.applyDispatchRequest(runstore.WithDispatchTiming(request.ctx, outcome.record), request)
		request.done <- outcome
		return
	}

	// Admission has closed. Cancellation of a single observer cannot cancel
	// adjacent accepted commands. Keep even a disconnected group bounded by
	// the earliest original deadline, and report only its committed results.
	deadline := started.Add(operationTimeout)
	for _, request := range group {
		if at, ok := request.ctx.Deadline(); ok && at.Before(deadline) {
			deadline = at
		}
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	var shared fixedDispatchOutcome
	results, err := dispatchTransaction(runstore.WithDispatchTiming(ctx, shared.record), r.db.Client(), func(tx context.Context) ([]dispatchResult, error) {
		return r.applyFixedDispatchGroup(tx, group)
	})
	var rejected fixedDispatchGroupRejection
	canRetryIndividually := errors.As(err, &rejected)
	for i, request := range group {
		outcome := fixedDispatchOutcome{err: err, wait: started.Sub(request.queuedAt), batch: shared.txn, txn: shared.txn, retry: shared.retry}
		switch {
		case err == nil:
			outcome.result = results[i]
		case canRetryIndividually:
			if cancelErr := request.ctx.Err(); cancelErr != nil {
				outcome.err = cancelErr
			} else {
				outcome.result, outcome.err = r.applyDispatchRequest(runstore.WithDispatchTiming(request.ctx, outcome.record), request)
			}
		}
		request.done <- outcome
	}
}

// applyFixedDispatchGroup runs within one transaction callback. Only successful
// snapshot inserts change its admission view. Replay reads do not change it,
// and a retried transaction starts with a new view.
func (r *RunsRepo) applyFixedDispatchGroup(tx context.Context, group []*fixedDispatchRequest) ([]dispatchResult, error) {
	results := make([]dispatchResult, len(group))
	bucketLocked := false
	var admission dispatchAdmissionSnapshot
	var lockedProject domain.Project
	for i, request := range group {
		authorize, prepare := r.dispatchActions(request, &bucketLocked, &admission, &lockedProject)
		result, err := r.applyDispatchInTransaction(tx, request.entry, authorize, prepare)
		if err != nil {
			if rejectedFixedDispatch(err) {
				return nil, fixedDispatchGroupRejection{err}
			}
			return nil, err
		}
		results[i] = result
	}
	return results, nil
}
