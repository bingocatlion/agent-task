// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"maps"
	retryrand "math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"mantis.local/mantis/hub/storage"
)

const (
	maxGroupedTaskCommands = 4
	maxGroupedSingleTasks  = 10
	maxGroupedTaskDrafts   = 64
	taskCreationGatherTime = time.Millisecond
	taskCreationBurstWait  = 8 * time.Millisecond
	taskCreationPeerWindow = 20 * time.Millisecond
	taskCreationTimeout    = 15 * time.Second
	// Bound speculative planning I/O when a batch contains many dependencies.
	taskCreationPrefetchKeyLimit = 64
)

type taskCreationCommand struct {
	input   storage.RuntimeTaskBatch
	receipt taskReceipt
	ids     []string
}

// newTaskCreationCommand assigns coordinates once per invocation so a
// losing head comparison can replan without creating different immutable tasks.
func newTaskCreationCommand(in storage.RuntimeTaskBatch, receipt taskReceipt) taskCreationCommand {
	ids := make([]string, len(in.Drafts))
	for i := range ids {
		ids[i] = "task_" + rand.Text()
	}
	return taskCreationCommand{input: in, receipt: receipt, ids: ids}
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
	key := taskCreationReceiptKey(in, actor.ID)
	rows, found, err := readTaskReceipt(ctx, tx.snapshot, key, command.receipt)
	if err == nil && !found {
		rows, err = command.createBatch(ctx, tx, project, actor.ID, key)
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
	command    taskCreationCommand
	ctx        context.Context
	status     atomic.Uint32
	done       chan taskCreationOutcome
	enqueuedAt time.Time
}

type taskCreationQueue struct {
	mu      sync.Mutex
	pending map[string][]*queuedTaskCreation
	arrival map[string]chan struct{}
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
	if taskCreationProfileSink(ctx) != nil {
		call.enqueuedAt = time.Now()
	}
	tenant := command.input.Tenant
	q := &s.taskCreations
	q.mu.Lock()
	if q.pending == nil {
		q.pending = make(map[string][]*queuedTaskCreation)
	}
	_, active := q.pending[tenant]
	q.pending[tenant] = append(q.pending[tenant], call)
	if waiting := q.arrival[tenant]; waiting != nil {
		close(waiting)
		delete(q.arrival, tenant)
	}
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
	for first := true; ; first = false {
		calls := s.taskCreations.take(tenant)
		if len(calls) == 0 {
			return
		}
		if first {
			// Gather before pinning a root so a peer need not wait for us
			// while more requests are still arriving.
			authPending := s.taskAuth.activeFor(tenant)
			s.taskCreations.waitForFirstTaskCohort(context.Background(), tenant, calls, authPending, taskCreationBurstWait)
		}
		if s.publishTaskCreations(tenant, calls) && s.taskCreations.hasPending(tenant) {
			// The preceding publish observed another active stage. Give that
			// writer a chance to prepare on the new head before racing again.
			time.Sleep(taskCreationPeerWindow)
		}
	}
}

func (q *taskCreationQueue) hasPending(tenant string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.pending[tenant]) > 0
}

func (q *taskCreationQueue) take(tenant string) []*queuedTaskCreation {
	q.mu.Lock()
	defer q.mu.Unlock()
	queue := q.pending[tenant]
	calls, remaining := admitTaskCreations(queue, maxGroupedTaskCommands, false)
	if len(calls) == 0 {
		delete(q.pending, tenant)
	} else {
		q.pending[tenant] = remaining
	}
	return calls
}

func canExtendSingleTaskCohort(initial []*queuedTaskCreation) bool {
	return len(initial) < maxGroupedSingleTasks && !slices.ContainsFunc(initial, func(call *queuedTaskCreation) bool {
		return len(call.command.input.Drafts) != 1
	})
}

func (q *taskCreationQueue) waitForFirstTaskCohort(ctx context.Context, tenant string, initial []*queuedTaskCreation,
	authPending bool, limit time.Duration,
) {
	if !canExtendSingleTaskCohort(initial) {
		return
	}
	wait, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	q.mu.Lock()
	defer q.mu.Unlock()
	for wait.Err() == nil && q.partlyFilledSingleTaskCohort(tenant, len(initial), authPending) {
		if q.arrival == nil {
			q.arrival = make(map[string]chan struct{})
		}
		wake := make(chan struct{})
		q.arrival[tenant] = wake
		q.mu.Unlock()
		select {
		case <-wake:
		case <-wait.Done():
		}
		q.mu.Lock()
		delete(q.arrival, tenant)
	}
}

// The caller holds the queue lock. A queued multi-task command forms a boundary.
func (q *taskCreationQueue) partlyFilledSingleTaskCohort(tenant string, count int, authPending bool) bool {
	for _, call := range q.pending[tenant] {
		if call.status.Load() != taskCreationWaiting || call.ctx.Err() != nil {
			continue
		}
		if len(call.command.input.Drafts) != 1 {
			return false
		}
		count++
		if count >= maxGroupedSingleTasks {
			return false
		}
	}
	// A single ready request usually has no peers. Outstanding transport
	// authorization means another request can still reach this queue.
	return count > 1 || (count == 1 && authPending)
}

func (q *taskCreationQueue) takeReadySingles(tenant string, initial []*queuedTaskCreation) []*queuedTaskCreation {
	if !canExtendSingleTaskCohort(initial) {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	queue := q.pending[tenant]
	if len(queue) == 0 {
		return nil
	}
	late, remaining := admitTaskCreations(queue, maxGroupedSingleTasks-len(initial), true)
	q.pending[tenant] = remaining
	return late
}

func admitTaskCreations(queue []*queuedTaskCreation, limit int, singlesOnly bool) ([]*queuedTaskCreation, []*queuedTaskCreation) {
	calls := make([]*queuedTaskCreation, 0, min(len(queue), limit))
	drafts := 0
	i := 0
	for ; i < len(queue); i++ {
		call := queue[i]
		count := len(call.command.input.Drafts)
		if len(calls) == limit {
			break
		}
		if call.ctx.Err() != nil {
			call.status.CompareAndSwap(taskCreationWaiting, taskCreationCanceled)
		}
		if call.status.Load() != taskCreationWaiting {
			continue
		}
		if (singlesOnly && count != 1) || drafts+count > maxGroupedTaskDrafts {
			break
		}
		if call.status.CompareAndSwap(taskCreationWaiting, taskCreationAdmitted) {
			drafts += count
			calls = append(calls, call)
		}
	}
	clear(queue[:i])
	return calls, queue[i:]
}

// Each command keeps its own authorization context. Only the deadline and
// cancellation belong to the shared publication, not the request values.
type taskCreationContext struct {
	context.Context
	values context.Context
}

func (ctx taskCreationContext) Value(key any) any { return ctx.values.Value(key) }

type competingPublicationKey struct{}

func (s *TenantStore) publishTaskCreations(tenant string, calls []*queuedTaskCreation) bool {
	ctx, cancel := context.WithTimeout(context.Background(), taskCreationTimeout)
	defer cancel()
	ctx, clock := startTaskCreationBatchClock(ctx)
	initial, fixed := len(calls), false
	var competing bool
	ctx = context.WithValue(ctx, competingPublicationKey{}, &competing)

	var attempts, results []taskCreationOutcome
	var err error
	for range runtimeCASAttempts {
		attempts = nil
		results, err = runRuntimeMutationWithStage(ctx, s, tenant, true, func(tx *runtimeMutation) ([]taskCreationOutcome, error) {
			competing = false
			if !fixed {
				fixed = true
				// The pinned root is ready. Admit eligible requests that
				// arrived while waiting, then keep the cohort across retries.
				late := s.taskCreations.takeReadySingles(tenant, calls)
				if len(late) != 0 {
					clock.markLateAdmission()
					calls = append(calls, late...)
				}
			}
			var err error
			attempts, err = planTaskCreations(ctx, tx, calls)
			return attempts, err
		})
		setTaskCreationPhase(ctx, taskCreationOther)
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
	clock.report(calls, initial)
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
	return err == nil && competing
}

func planTaskCreations(ctx context.Context, tx *runtimeMutation, calls []*queuedTaskCreation) ([]taskCreationOutcome, error) {
	// If speculative prefetch fails, ordinary lookups still check authority and
	// surface faults for the paths each command actually uses.
	if err := prefetchTaskCreationPaths(ctx, tx.snapshot, calls); err != nil && ctx.Err() != nil {
		return nil, err
	}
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

// prefetchTaskCreationPaths uses one pinned root. The planner continues to read
// through the staged overlay and enforce each command's permissions and deadline.
func prefetchTaskCreationPaths(ctx context.Context, snapshot Snapshot, calls []*queuedTaskCreation) error {
	if _, ok := snapshot.store.db.(batchNodeReader); !ok || len(calls) < 2 {
		return nil
	}
	keys := make(map[string]struct{})
	credentials := make(map[string][]storage.RuntimeTaskBatch)
	directories := make(map[string]string)
	for _, call := range calls {
		in := call.command.input
		credential, directory := credentialKey(in.Credential), taskDirectoryKey(in.Project)
		credentials[credential] = append(credentials[credential], in)
		directories[directory] = in.Project
		keys[credential], keys[directory], keys["project/"+in.Project] = struct{}{}, struct{}{}, struct{}{}
		if in.Change != "" {
			keys[runtimePlanKey(in.Project, in.Change)] = struct{}{}
		}
		for _, draft := range in.Drafts {
			for _, dependency := range draft.DependsOn {
				keys[taskRecordKey(in.Project, dependency)] = struct{}{}
				if len(keys) > taskCreationPrefetchKeyLimit {
					return nil
				}
			}
		}
	}
	for _, call := range calls {
		for _, id := range call.command.ids {
			if len(keys) >= taskCreationPrefetchKeyLimit {
				break
			}
			keys[taskRecordKey(call.command.input.Project, id)] = struct{}{}
		}
	}
	return snapshot.prefetchKeyPaths(ctx, slices.Sorted(maps.Keys(keys)), func(key string, body []byte) ([]string, error) {
		if project, found := directories[key]; found {
			var count int
			if json.Unmarshal(body, &count) == nil && count > 0 && count%taskPositionPageSize != 0 {
				return []string{taskDirectoryPageKey(project, count)}, nil
			}
			return nil, nil
		}
		inputs := credentials[key]
		var token runtimeCredential
		if len(inputs) == 0 || json.Unmarshal(body, &token) != nil || !storage.ValidRuntimeIdentifier(token.Agent) {
			return nil, nil
		}
		paths := []string{"agent/" + token.Agent}
		for _, in := range inputs {
			if token.Agent == runtimeOwner {
				paths = append(paths, taskCreationReceiptKey(in, token.Agent))
			} else if token.Project == in.Project {
				paths = append(paths, grantKey(in.Project, token.Agent), taskCreationReceiptKey(in, token.Agent))
			}
		}
		return paths, nil
	})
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
