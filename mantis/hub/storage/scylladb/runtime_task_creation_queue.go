// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	retryrand "math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"mantis.local/mantis/hub/storage"
)

const (
	maxGroupedTaskCommands = 4
	maxGroupedTaskDrafts   = 64
	taskCreationGatherTime = time.Millisecond
	taskCreationTimeout    = 15 * time.Second
)

type taskCreationCommand struct {
	input   storage.RuntimeTaskBatch
	receipt taskReceipt
}

type taskCreationOutcome struct {
	tasks      []storage.RuntimeTask
	receiptKey string
	err        error
}

func (command taskCreationCommand) plan(ctx context.Context, tx *runtimeMutation) taskCreationOutcome {
	in := command.input
	actor, expires, err := authorizeTaskCreation(ctx, tx.snapshot, in)
	if err != nil {
		return taskCreationOutcome{err: err}
	}
	tx.deadline = expires
	project, err := projectRecord(ctx, tx.snapshot, in.Project)
	if err != nil {
		return taskCreationOutcome{err: err}
	}
	key := "receipt/create-task/" + in.Project + "/" + actor.ID + "/" + in.RequestID
	rows, found, err := readTaskReceipt(ctx, tx.snapshot, key, command.receipt)
	if err == nil && !found {
		rows, err = createTaskBatch(ctx, tx, in, project, actor.ID, key, command.receipt)
	}
	return taskCreationOutcome{tasks: rows, receiptKey: key, err: err}
}

func (s *TenantStore) executeTaskCreation(ctx context.Context, command taskCreationCommand) taskCreationOutcome {
	var receiptKey string
	rows, err := runRuntimeMutationWithStage(ctx, s, command.input.Tenant, true, func(tx *runtimeMutation) ([]storage.RuntimeTask, error) {
		result := command.plan(ctx, tx)
		receiptKey = result.receiptKey
		return result.tasks, result.err
	})
	return taskCreationOutcome{tasks: rows, receiptKey: receiptKey, err: err}
}

const (
	taskCreationWaiting uint32 = iota
	taskCreationAdmitted
	taskCreationCanceled
)

type queuedTaskCreation struct {
	command taskCreationCommand
	ctx     context.Context
	status  atomic.Uint32
	done    chan taskCreationOutcome
}

type taskCreationQueue struct {
	mu      sync.Mutex
	pending map[string][]*queuedTaskCreation
}

func (s *TenantStore) enqueueTaskCreation(ctx context.Context, command taskCreationCommand) taskCreationOutcome {
	if err := ctx.Err(); err != nil {
		return taskCreationOutcome{err: err}
	}
	// Once admitted, the command can finish after the caller disconnects. Own all
	// mutable request fields before returning control to that caller.
	command.input.Drafts = slices.Clone(command.input.Drafts)
	for i := range command.input.Drafts {
		row := &command.input.Drafts[i]
		row.Labels = slices.Clone(row.Labels)
		row.DependsOn = slices.Clone(row.DependsOn)
		row.DependsRefs = slices.Clone(row.DependsRefs)
	}
	call := &queuedTaskCreation{command: command, ctx: ctx, done: make(chan taskCreationOutcome, 1)}
	tenant := command.input.Tenant
	q := &s.taskCreations
	q.mu.Lock()
	if q.pending == nil {
		q.pending = make(map[string][]*queuedTaskCreation)
	}
	_, active := q.pending[tenant]
	q.pending[tenant] = append(q.pending[tenant], call)
	q.mu.Unlock()
	if !active {
		go s.drainTaskCreations(tenant)
	}

	select {
	case result := <-call.done:
		return result
	case <-ctx.Done():
		if call.status.CompareAndSwap(taskCreationWaiting, taskCreationCanceled) || call.status.Load() == taskCreationCanceled {
			return taskCreationOutcome{err: ctx.Err()}
		}
		select {
		case result := <-call.done:
			return result
		default:
			return taskCreationOutcome{err: ErrCommitUnknown}
		}
	}
}

func (s *TenantStore) drainTaskCreations(tenant string) {
	time.Sleep(taskCreationGatherTime)
	for {
		calls := s.taskCreations.take(tenant)
		if len(calls) == 0 {
			return
		}
		s.publishTaskCreations(tenant, calls)
	}
}

func (q *taskCreationQueue) take(tenant string) []*queuedTaskCreation {
	q.mu.Lock()
	defer q.mu.Unlock()
	queue := q.pending[tenant]
	calls := make([]*queuedTaskCreation, 0, min(len(queue), maxGroupedTaskCommands))
	drafts := 0
	i := 0
	for ; i < len(queue); i++ {
		call := queue[i]
		count := len(call.command.input.Drafts)
		if len(calls) == maxGroupedTaskCommands || drafts+count > maxGroupedTaskDrafts {
			break
		}
		if call.ctx.Err() != nil {
			call.status.CompareAndSwap(taskCreationWaiting, taskCreationCanceled)
		}
		if call.status.CompareAndSwap(taskCreationWaiting, taskCreationAdmitted) {
			drafts += count
			calls = append(calls, call)
		}
	}
	clear(queue[:i])
	if len(calls) == 0 {
		delete(q.pending, tenant)
	} else {
		q.pending[tenant] = queue[i:]
	}
	return calls
}

// Each command keeps its own authorization context. Only the deadline and
// cancellation belong to the shared publication, not the request values.
type taskCreationContext struct {
	context.Context
	values context.Context
}

func (ctx taskCreationContext) Value(key any) any { return ctx.values.Value(key) }

func (s *TenantStore) publishTaskCreations(tenant string, calls []*queuedTaskCreation) {
	ctx, cancel := context.WithTimeout(context.Background(), taskCreationTimeout)
	defer cancel()

	var attempts, results []taskCreationOutcome
	var err error
	for range runtimeCASAttempts {
		attempts = nil
		results, err = runRuntimeMutationWithStage(ctx, s, tenant, true, func(tx *runtimeMutation) ([]taskCreationOutcome, error) {
			var err error
			attempts, err = planTaskCreations(ctx, tx, calls)
			return attempts, err
		})
		var fault *storage.TaskClaimError
		if !errors.As(err, &fault) || errors.Is(err, ErrCommitUnknown) || ctx.Err() != nil {
			break
		}
		switch fault.Code {
		case "UNAUTHORIZED":
			// A member expired before the root compare. Plan again so the
			// expired member is rejected without rejecting the other commands.
			continue
		case "CONFLICT":
			// The compare was known to lose. Let the other session advance
			// before reading a fresh root and resubmitting this same cohort.
			select {
			case <-ctx.Done():
			case <-time.After(time.Duration(4+retryrand.IntN(9)) * time.Millisecond):
				continue
			}
		}
		break
	}
	for i, call := range calls {
		if err == nil {
			call.done <- results[i]
			continue
		}
		var prior taskCreationOutcome
		if i < len(attempts) {
			prior = attempts[i]
		}
		var fault *storage.TaskClaimError
		if errors.As(prior.err, &fault) && errors.Is(err, ErrCommitUnknown) {
			call.done <- prior
			continue
		}
		call.done <- taskCreationOutcome{receiptKey: prior.receiptKey, err: err}
	}
}

func planTaskCreations(ctx context.Context, tx *runtimeMutation, calls []*queuedTaskCreation) ([]taskCreationOutcome, error) {
	attempts := make([]taskCreationOutcome, len(calls))
	pending := make(map[string]Mutation)
	offsets := make(map[string]int)
	for i, call := range calls {
		child := runtimeMutation{snapshot: tx.snapshot}
		child.snapshot.pending = pending
		attempt := call.command.plan(taskCreationContext{Context: ctx, values: call.ctx}, &child)
		attempts[i] = attempt
		if attempt.err != nil {
			var fault *storage.TaskClaimError
			if !errors.As(attempt.err, &fault) {
				return attempts, attempt.err
			}
			continue
		}
		mergeTaskCreation(tx, &child, pending, offsets)
	}
	return attempts, nil
}

func mergeTaskCreation(tx, child *runtimeMutation, pending map[string]Mutation, offsets map[string]int) {
	if len(child.changes) > 0 && !child.deadline.IsZero() && (tx.deadline.IsZero() || child.deadline.Before(tx.deadline)) {
		tx.deadline = child.deadline
	}
	for _, edit := range child.changes {
		pending[edit.Key] = edit
		if offset, exists := offsets[edit.Key]; exists {
			tx.changes[offset] = edit
		} else {
			offsets[edit.Key] = len(tx.changes)
			tx.changes = append(tx.changes, edit)
		}
	}
}
