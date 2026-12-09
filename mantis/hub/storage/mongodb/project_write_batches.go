// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"mantis.local/mantis/hub/storage"
)

const (
	projectBatchLimit       = 4
	projectBatchQueueLimit  = 32
	projectBatchGather      = time.Millisecond
	projectBatchWriterYield = 8 * time.Millisecond
)

const (
	projectCommandWaiting uint32 = iota
	projectCommandAdmitted
	projectCommandCanceled
)

type projectWriteBatches struct {
	mu      sync.Mutex
	pending map[projectID][]*projectBatchCommand
}

type projectBatchCommand struct {
	enqueuedAt time.Time
	ctx        context.Context
	apply      func(context.Context) error
	lookup     func(context.Context) (bool, error)
	runAlone   func() error
	recover    func(error) error
	status     atomic.Uint32
	done       chan error
}

func runProjectBatchCommand[T any](ctx context.Context, s *Store, scope projectID, requestID string, eligible bool,
	apply func(context.Context, bool) (T, error),
) (T, error) {
	direct := func() (T, error) {
		return runTenantMutationWithContendedReceipt(ctx, s, scope, requestID, apply)
	}
	if !eligible || !s.writeAdmission {
		return direct()
	}
	var result T
	readback := func(snapshot context.Context) (T, error) { return apply(snapshot, true) }
	cmd := &projectBatchCommand{
		ctx:  ctx,
		done: make(chan error, 1),
		apply: func(tx context.Context) (err error) {
			result, err = apply(tx, false)
			return err
		},
		runAlone: func() (err error) {
			result, err = direct()
			return err
		},
		recover: func(commitErr error) (err error) {
			if requestID == "" {
				// A legacy checkpoint has no durable receipt to recover.
				var uncertain *storage.TaskClaimError
				if errors.As(commitErr, &uncertain) && uncertain.Code == "COMMIT_UNKNOWN" {
					return probeError(ctx, "MongoDB could not confirm the transaction")
				}
				return commitErr
			}
			var zero T
			result, err = recoverTenantMutationReceipt(ctx, s, requestID, zero, commitErr, readback)
			return err
		},
	}
	if requestID != "" {
		cmd.lookup = func(snapshot context.Context) (found bool, err error) {
			result, found, err = resolveContendedReceipt(snapshot, s, readback, nil)
			return found, err
		}
	}
	if storage.ProjectWriteQueueTiming(ctx) != nil {
		cmd.enqueuedAt = time.Now()
	}
	if !s.enqueueProjectBatchCommand(scope, cmd) {
		return direct()
	}
	var err error
	select {
	case err = <-cmd.done:
	case <-ctx.Done():
		if cmd.status.CompareAndSwap(projectCommandWaiting, projectCommandCanceled) || cmd.status.Load() == projectCommandCanceled {
			var zero T
			return zero, publicTransactionError(ctx, ctx.Err())
		}
		// The admitted transaction observes cancellation. Wait for its outcome
		// so a deadline before commit does not masquerade as an unknown commit.
		err = <-cmd.done
	}
	if err != nil {
		var zero T
		return zero, err
	}
	return result, nil
}

func (s *Store) enqueueProjectBatchCommand(scope projectID, cmd *projectBatchCommand) bool {
	queue := &s.projectBatches
	queue.mu.Lock()
	current, active := queue.pending[scope]
	if len(current) >= projectBatchQueueLimit {
		queue.mu.Unlock()
		return false
	}
	if queue.pending == nil {
		queue.pending = make(map[projectID][]*projectBatchCommand)
	}
	queue.pending[scope] = append(current, cmd)
	queue.mu.Unlock()
	if !active {
		go s.drainProjectBatches(scope)
	}
	return true
}

func (s *Store) drainProjectBatches(scope projectID) {
	gatherStartedAt := time.Now()
	time.Sleep(projectBatchGather)
	gatheredAt := time.Now()
	yield := false
	for {
		queue := &s.projectBatches
		queue.mu.Lock()
		current := queue.pending[scope]
		if len(current) == 0 {
			delete(queue.pending, scope)
			queue.mu.Unlock()
			return
		}
		if yield {
			queue.mu.Unlock()
			// Let a peer retry admission before this Hub starts another batch.
			// A finished transaction holds no database locks during this pause.
			time.Sleep(projectBatchWriterYield)
			yield = false
			continue
		}
		count := min(len(current), projectBatchLimit)
		cmds := append([]*projectBatchCommand(nil), current[:count]...)
		clear(current[:count])
		queue.pending[scope] = current[count:]
		queue.mu.Unlock()

		admitted := cmds[:0]
		for _, cmd := range cmds {
			if cmd.ctx.Err() == nil && cmd.status.CompareAndSwap(projectCommandWaiting, projectCommandAdmitted) {
				admitted = append(admitted, cmd)
			}
		}
		for _, cmd := range admitted {
			if !cmd.enqueuedAt.IsZero() {
				var gather time.Duration
				wait := time.Since(cmd.enqueuedAt)
				if cmd.enqueuedAt.Before(gatheredAt) {
					start := cmd.enqueuedAt
					if start.Before(gatherStartedAt) {
						start = gatherStartedAt
					}
					gather = gatheredAt.Sub(start)
				}
				storage.ProjectWriteQueueTiming(cmd.ctx)(gather, wait-gather, len(admitted))
			}
		}
		if len(admitted) == 1 {
			admitted[0].done <- admitted[0].runAlone()
		} else if len(admitted) > 1 {
			yield = s.commitProjectBatch(scope, admitted)
		}
	}
}

type projectBatchRetryKey struct{}

type projectBatchContext struct {
	context.Context
	caller context.Context
}

func (ctx projectBatchContext) Value(key any) any {
	if value := ctx.Context.Value(key); value != nil {
		return value
	}
	return ctx.caller.Value(key)
}

func (s *Store) commitProjectBatch(scope projectID, cmds []*projectBatchCommand) bool {
	batch, cancel := context.WithCancel(context.Background())
	defer cancel()
	stops := make(map[*projectBatchCommand]func() bool, len(cmds))
	for _, cmd := range cmds {
		stops[cmd] = context.AfterFunc(cmd.ctx, cancel)
		defer stops[cmd]()
	}
	ctx := storage.WithWriteConflictTiming(context.WithValue(batch, projectBatchRetryKey{}, true), func(phase storage.WriteConflictPhase, wait time.Duration) {
		for _, cmd := range cmds {
			if observe := storage.WriteConflictTiming(cmd.ctx); observe != nil {
				observe(phase, wait)
			}
		}
	})
	bodyRejected := false
	write := guardedTenantWrite(s, tenantWriteLane(scope), func(tx context.Context) (bool, error) {
		bodyRejected = false
		for _, cmd := range cmds {
			if cmd.ctx.Err() != nil {
				cancel()
				return false, batch.Err()
			}
			if err := cmd.apply(projectBatchContext{Context: tx, caller: cmd.ctx}); err != nil {
				var domain *storage.TaskClaimError
				bodyRejected = errors.As(err, &domain)
				return false, err
			}
		}
		return true, nil
	})
	_, err := executeTransaction(ctx, s.db.Client(), "project-batch", true, false, write, func(snapshot context.Context) (bool, bool, error) {
		// Resolve existing receipts under contention without writing admission or
		// delaying them behind members that still need to publish a new result.
		pending := cmds[:0]
		for _, cmd := range cmds {
			if cmd.lookup != nil && cmd.ctx.Err() == nil {
				found, lookupErr := cmd.lookup(projectBatchContext{Context: snapshot, caller: cmd.ctx})
				if found || lookupErr != nil {
					stops[cmd]()
					cmd.done <- lookupErr
					continue
				}
			}
			pending = append(pending, cmd)
		}
		cmds = pending
		return true, len(cmds) == 0, nil
	})
	var domain *storage.TaskClaimError
	reconcile := errors.As(err, &domain) && (domain.Code == "COMMIT_UNKNOWN" || domain.Code == "STORAGE_FROZEN")
	retryIndividually := bodyRejected || batch.Err() != nil
	if err != nil && (reconcile || retryIndividually) {
		live := cmds[:0]
		for _, cmd := range cmds {
			if cmd.ctx.Err() == nil {
				live = append(live, cmd)
			} else if reconcile {
				cmd.done <- cmd.recover(err)
			} else {
				cmd.done <- publicTransactionError(cmd.ctx, cmd.ctx.Err())
			}
		}
		cmds = live
	}
	for _, cmd := range cmds {
		switch {
		case err == nil:
			cmd.done <- nil
		case reconcile:
			cmd.done <- cmd.recover(err)
		case retryIndividually:
			// The original commands each re-evaluate against committed state.
			cmd.done <- cmd.runAlone()
		default:
			cmd.done <- err
		}
	}
	return err == nil && len(cmds) > 0
}
