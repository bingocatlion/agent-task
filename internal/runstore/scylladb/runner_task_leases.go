// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func (r *RunnerTasksRepo) updateTask(ctx context.Context, next scyllaTaskRow, condition leaseCondition, result []byte) (bool, error) {
	applied, _, err := r.updateTaskWithOperation(ctx, next, condition, result)
	return applied, err
}

func (r *RunnerTasksRepo) updateTaskWithOperation(ctx context.Context, next scyllaTaskRow, condition leaseCondition, result []byte) (bool, gocql.UUID, error) {
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, gocql.UUID{}, err
	}
	clause := ` SET task_status = ?, desired_state = ?, lease_owner = ?, attempt = ?, lease_until_ms = ?,
		updated_ms = ?, started_ms = ?, completed_ms = ?, task_version = ?, operation_id = ?, lease_expired = ?`
	args := []any{next.status, next.desired, next.owner, next.attempt, next.lease, next.updated, next.started, next.completed, next.version + 1, op, next.leaseExpired}
	if result != nil {
		clause += `, result_payload = ?`
		args = append(args, result)
	}
	args = append(args, next.id, next.version)
	query := `UPDATE ` + r.authority + clause + ` WHERE task_id = ? AND cursor = 0 IF task_version = ?` + string(condition)
	applied, err := r.cas(ctx, query, args...)
	applied, err = r.confirmTaskCAS(ctx, next.id, next.version+1, op, applied, err)
	return applied, op, err
}

func acceptsTaskProvider(providers []string, provider string) bool {
	return slices.ContainsFunc(providers, func(s string) bool { return strings.TrimSpace(s) == provider })
}

func matchingQueueCandidate(row scyllaTaskRow, candidate taskCandidate, runnerID string) bool {
	return row.version > 0 && row.id == candidate.id && row.created == candidate.created && row.runner == runnerID
}

func eligibleQueuedTask(row scyllaTaskRow, reclaimed bool) bool {
	return row.status == domain.RunnerTaskQueued && row.attempt < row.maxAttempts && (row.attempt == 0 || reclaimed)
}

func (r *RunnerTasksRepo) RunnerTaskAvailable(runnerID string, providers []string, allowReclaimed bool) (bool, error) {
	if runnerID == "" || !acceptsTaskProvider(providers, "terminal") && !acceptsTaskProvider(providers, "codex") {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	if enabled, err := r.registry.RunnerQueueState(ctx, runnerID); err != nil || !enabled {
		return false, err
	}
	available := false
	err := r.walkQueueCandidates(ctx, runnerID, func(candidate taskCandidate) (bool, error) {
		row, err := r.readTask(ctx, candidate.id, r.nativeRuns != nil)
		if err == nil && matchingQueueCandidate(row, candidate, runnerID) && row.terminal() {
			_ = r.cleanTaskCandidates(ctx, row)
		}
		available = err == nil && matchingQueueCandidate(row, candidate, runnerID) && eligibleQueuedTask(row, allowReclaimed) && acceptsTaskProvider(providers, row.provider)
		if !available {
			return false, err
		}
		err = r.authorizeQueuedNativeTask(ctx, row)
		available = err == nil
		if errors.Is(err, errNativeTaskNotEligible) {
			return false, nil
		}
		return available, err
	})
	return available, err
}

func (r *RunnerTasksRepo) ClaimRunnerTask(runnerID string, providers []string, _ time.Time, ttl time.Duration, allowReclaimed bool) (domain.RunnerTask, bool, error) {
	if runnerID == "" || ttl <= 0 {
		return domain.RunnerTask{}, false, runnertaskstore.ErrLeaseLost
	}
	if !acceptsTaskProvider(providers, "terminal") && !acceptsTaskProvider(providers, "codex") {
		return domain.RunnerTask{}, false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	if enabled, err := r.registry.RunnerQueueState(ctx, runnerID); err != nil || !enabled {
		return domain.RunnerTask{}, false, err
	}
	var task domain.RunnerTask
	err := r.walkQueueCandidates(ctx, runnerID, func(candidate taskCandidate) (bool, error) {
		var err error
		task, err = r.claimCandidate(ctx, candidate, runnerID, providers, ttl, allowReclaimed)
		return task.ID != "", err
	})
	return task, task.ID != "" && err == nil, err
}

func (r *RunnerTasksRepo) claimCandidate(ctx context.Context, candidate taskCandidate, runnerID string, providers []string, ttl time.Duration, allowReclaimed bool) (domain.RunnerTask, error) {
	for range taskMutationLimit {
		next, err := r.readTask(ctx, candidate.id, r.nativeRuns != nil)
		if err == nil && matchingQueueCandidate(next, candidate, runnerID) && next.terminal() {
			_ = r.cleanTaskCandidates(ctx, next)
		}
		if err != nil || !matchingQueueCandidate(next, candidate, runnerID) || !eligibleQueuedTask(next, allowReclaimed) || !acceptsTaskProvider(providers, next.provider) {
			return domain.RunnerTask{}, err
		}
		if enabled, err := r.registry.RunnerQueueState(ctx, runnerID); err != nil || !enabled {
			return domain.RunnerTask{}, err
		}
		if err := r.authorizeQueuedNativeTask(ctx, next); err != nil {
			if errors.Is(err, errNativeTaskNotEligible) {
				return domain.RunnerTask{}, nil
			}
			return domain.RunnerTask{}, err
		}
		next.status, next.owner, next.desired = domain.RunnerTaskLeased, runnerID, ""
		next.attempt++
		next.started = 0
		next.updated, next.lease = next.now.UnixMilli(), next.now.Add(max(ttl, time.Millisecond)).UnixMilli()
		applied, operation, err := r.updateTaskWithOperation(ctx, next, noLeaseCondition, nil)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		if !applied {
			continue
		}
		authority, err := r.readTask(ctx, next.id, true)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		if enabled, err := r.registry.RunnerQueueState(ctx, runnerID); err != nil || !enabled {
			return domain.RunnerTask{}, err
		}
		if !authority.hasLease(runnerID, next.attempt) {
			return domain.RunnerTask{}, nil
		}
		if err := r.authorizeQueuedNativeTask(ctx, authority); err != nil {
			if errors.Is(err, errNativeTaskNotEligible) {
				return domain.RunnerTask{}, nil
			}
			return domain.RunnerTask{}, err
		}
		task, err := authority.task()
		if err == nil && authority.operation == operation {
			task.UnissuedClaimOperation = operation.String()
		}
		return task, err
	}
	return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
}

func (r *RunnerTasksRepo) ReleaseUnissuedClaim(ctx context.Context, task domain.RunnerTask) error {
	operation, err := gocql.ParseUUID(task.UnissuedClaimOperation)
	if err != nil || operation == (gocql.UUID{}) || task.ID == "" || task.LeaseOwner == "" {
		return runnertaskstore.ErrLeaseLost
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	row, err := r.readTask(ctx, task.ID, false)
	if err != nil {
		return err
	}
	if row.operation != operation || !row.hasLease(task.LeaseOwner, task.Attempt) ||
		row.status != domain.RunnerTaskLeased || row.started != 0 || row.desired != "" {
		return runnertaskstore.ErrLeaseLost
	}
	// The exact original lease is still untouched and was never sent. Return
	// its attempt so a one-attempt native command remains eligible to run.
	row.status, row.owner, row.lease = domain.RunnerTaskQueued, "", 0
	row.attempt--
	row.updated = max(row.updated, row.now.UnixMilli())
	applied, err := r.updateTask(ctx, row, liveLease, nil)
	if err != nil {
		return err
	}
	if !applied {
		return runnertaskstore.ErrLeaseLost
	}
	return nil
}

func (row scyllaTaskRow) hasLease(runnerID string, attempt int) bool {
	return attempt > 0 && row.leased() && row.attempt == attempt && row.owner == runnerID && row.lease > row.now.UnixMilli()
}

func (r *RunnerTasksRepo) writeLeasedTask(id, runnerID string, attempt int, readInput bool, apply func(context.Context, *scyllaTaskRow) error) (scyllaTaskRow, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	for range taskMutationLimit {
		row, err := r.readTask(ctx, id, readInput)
		if err != nil {
			return scyllaTaskRow{}, err
		}
		if !row.hasLease(runnerID, attempt) {
			return scyllaTaskRow{}, runnertaskstore.ErrLeaseLost
		}
		if err := apply(ctx, &row); err != nil {
			return scyllaTaskRow{}, err
		}
		row.updated = max(row.updated, row.now.UnixMilli())
		applied, err := r.updateTask(ctx, row, liveLease, nil)
		if err != nil || applied {
			return row, err
		}
	}
	return scyllaTaskRow{}, runnertaskstore.ErrLeaseLost
}

func (r *RunnerTasksRepo) StartRunnerTask(id, runnerID string, attempt int, _ time.Time) error {
	_, err := r.writeLeasedTask(id, runnerID, attempt, r.nativeRuns != nil, func(ctx context.Context, row *scyllaTaskRow) error {
		if r.nativeRuns != nil {
			task, err := row.task()
			if err != nil {
				return err
			}
			if task.Action == domain.RunnerTaskActionCleanupRun {
				if err := r.authorizeFixedRunnerCleanup(ctx, task); err != nil {
					if errors.Is(err, errNativeTaskNotEligible) {
						return runnertaskstore.ErrLeaseLost
					}
					return err
				}
				if task.ExpectedWorkspaceIdentity != "" && row.desired != "" {
					return runnertaskstore.ErrLeaseLost
				}
			} else {
				if task.Invocation != nil && task.Invocation.RequireWorkspaceIdentity {
					if err := r.authorizeBoundWorkspaceRunner(ctx, task); err != nil {
						if errors.Is(err, errNativeTaskNotEligible) {
							return runnertaskstore.ErrLeaseLost
						}
						return err
					}
				}
				if _, err := r.startFixedNativeScriptTask(ctx, *row); err != nil {
					if errors.Is(err, runstore.ErrRunLeaseLost) || errors.Is(err, errNativeTaskNotEligible) {
						return runnertaskstore.ErrLeaseLost
					}
					return err
				}
			}
		}
		row.status = domain.RunnerTaskRunning
		if row.started == 0 {
			row.started = row.now.UnixMilli()
		}
		return nil
	})
	return err
}

func (r *RunnerTasksRepo) RenewRunnerTaskLease(id, runnerID string, attempt int, ttl time.Duration, _ time.Time) (string, error) {
	if ttl <= 0 {
		return "", runnertaskstore.ErrLeaseLost
	}
	row, err := r.writeLeasedTask(id, runnerID, attempt, false, func(_ context.Context, row *scyllaTaskRow) error {
		row.lease = row.now.Add(max(ttl, time.Millisecond)).UnixMilli()
		return nil
	})
	return row.desired, err
}

func finishTaskRow(row *scyllaTaskRow, status string) {
	row.status, row.desired, row.owner, row.lease = status, "", "", 0
	row.completed = row.now.UnixMilli()
	row.updated = max(row.updated, row.completed)
}

func (r *RunnerTasksRepo) CompleteRunnerTask(id, runnerID string, attempt int, status string, exitCode *int,
	result, errMsg string, artifacts map[string]string, outputs *domain.RunnerTaskOutputs, now time.Time,
) error {
	_, err := r.CompleteRunnerTaskWithOutcome(id, runnerID, attempt, status, exitCode, result, errMsg, artifacts, outputs, now)
	return err
}

func (row scyllaTaskRow) matchesTerminalCompletion(runnerID string, attempt int, status string) bool {
	return row.terminal() && !row.leaseExpired && row.completed > 0 &&
		runnerID != "" && row.runner == runnerID && attempt > 0 && row.attempt == attempt && row.status == status
}

func encodeRunnerTaskCompletion(exitCode *int, result, errMsg string, artifacts map[string]string, outputs *domain.RunnerTaskOutputs) ([]byte, error) {
	if outputs != nil && len(outputs.Patches) != 0 {
		return nil, runnertaskstore.ErrCompletionPatchesUnsupported
	}
	return encodeTaskSnapshot(scyllaTaskResult{exitCode, result, errMsg, artifacts, outputs})
}

func (r *RunnerTasksRepo) verifyRunnerTaskCompletion(ctx context.Context, row scyllaTaskRow, payload []byte) error {
	evidence, err := r.readTask(ctx, row.id, true)
	if err != nil {
		return err
	}
	if evidence.version != row.version || evidence.operation != row.operation {
		return ErrRunnerTaskCommitUnknown
	}
	if !bytes.Equal(evidence.result, payload) {
		return runnertaskstore.ErrLeaseLost
	}
	return nil
}

// VerifyRunnerTaskCompletion acknowledges an exact durable terminal receipt.
// A live or absent task has no receipt; an unrelated or expired terminal row
// is a conflict. Neither case can authorize new output transfers.
func (r *RunnerTasksRepo) VerifyRunnerTaskCompletion(ctx context.Context, id, runnerID string, attempt int,
	status string, exitCode *int, result, errMsg string, artifacts map[string]string, outputs *domain.RunnerTaskOutputs,
) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	row, err := r.readTask(ctx, id, false)
	if err != nil || !row.terminal() {
		return false, err
	}
	if !row.matchesTerminalCompletion(runnerID, attempt, status) {
		return false, runnertaskstore.ErrLeaseLost
	}
	payload, err := encodeRunnerTaskCompletion(exitCode, result, errMsg, artifacts, outputs)
	if err != nil {
		return false, err
	}
	err = r.verifyRunnerTaskCompletion(ctx, row, payload)
	return err == nil, err
}

// CompleteRunnerTaskWithOutcome reports whether this call committed the
// terminal row. An identical terminal replay does not notify consumers again.
func (r *RunnerTasksRepo) CompleteRunnerTaskWithOutcome(id, runnerID string, attempt int, status string, exitCode *int,
	result, errMsg string, artifacts map[string]string, outputs *domain.RunnerTaskOutputs, _ time.Time,
) (bool, error) {
	if !terminalTaskStatus(status) || attempt <= 0 || runnerID == "" {
		return false, runnertaskstore.ErrLeaseLost
	}
	payload, err := encodeRunnerTaskCompletion(exitCode, result, errMsg, artifacts, outputs)
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	for range taskMutationLimit {
		checkCleanup := status == domain.RunnerTaskSuccess && strings.HasPrefix(id, fixedNativeCleanupTaskPrefix)
		checkExisting := status == domain.RunnerTaskSuccess && (strings.HasPrefix(id, fixedNativeReworkTaskPrefix) || strings.HasPrefix(id, fixedNativeNextPrefix))
		row, err := r.readTask(ctx, id, checkCleanup || checkExisting)
		if err != nil {
			return false, err
		}
		if row.matchesTerminalCompletion(runnerID, attempt, status) {
			return false, r.verifyRunnerTaskCompletion(ctx, row, payload)
		}
		if !row.hasLease(runnerID, attempt) {
			return false, runnertaskstore.ErrLeaseLost
		}
		if row.provider == "codex" {
			if len(artifacts) != 0 || outputs != nil && (len(outputs.Files)+len(outputs.Recovered) != 0 || outputs.WorkspaceCleanupWitness != "") {
				return false, runnertaskstore.ErrLeaseLost
			}
			if status != domain.RunnerTaskSuccess && outputs != nil {
				row, err = r.readTask(ctx, id, true)
				if err != nil {
					return false, err
				}
				task, err := row.task()
				if err != nil {
					return false, err
				}
				if r.nativeRuns == nil || !row.hasLease(runnerID, attempt) ||
					!reflect.DeepEqual(*outputs, domain.RunnerTaskOutputs{WorkspaceIdentity: task.ExpectedWorkspaceIdentity}) {
					return false, runnertaskstore.ErrLeaseLost
				}
			}
		}
		if checkCleanup {
			task, err := row.task()
			if err != nil {
				return false, err
			}
			if task.WorkspaceCleanupGeneration != 0 {
				if row.status != domain.RunnerTaskRunning || row.started <= 0 || !validNativeCleanupSuccess(task, exitCode, outputs) {
					return false, runnertaskstore.ErrLeaseLost
				}
				if err := r.authorizeFixedRunnerCleanup(ctx, task); err != nil {
					return false, err
				}
			}
		}
		if checkExisting {
			task, err := row.task()
			if err != nil {
				return false, err
			}
			if row.status != domain.RunnerTaskRunning || row.started <= 0 || !validExistingWorkspaceTask(task) && !validNativeAgentTask(task) ||
				exitCode == nil || *exitCode != 0 || outputs == nil || outputs.WorkspaceIdentity != task.ExpectedWorkspaceIdentity {
				return false, runnertaskstore.ErrLeaseLost
			}
			if r.nativeRuns == nil {
				return false, errNativeTaskNotEligible
			}
			if err := r.authorizeBoundWorkspaceRunner(ctx, task); err != nil {
				return false, err
			}
			if err := r.authorizeStartedNativeContinuation(ctx, row, true); err != nil {
				return false, err
			}
		}
		finishTaskRow(&row, status)
		applied, err := r.updateTask(ctx, row, liveLease, payload)
		if err != nil {
			return false, err
		}
		if applied {
			// Authority is already terminal; stale hints can only cause
			// extra reads and the reaper may remove them later.
			_ = r.cleanTaskCandidates(ctx, row)
			return true, nil
		}
	}
	return false, runnertaskstore.ErrLeaseLost
}
