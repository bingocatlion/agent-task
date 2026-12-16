// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runnertaskstore"

	"github.com/gocql/gocql"
)

func (r *RunnerTasksRepo) RunnerTasks() []domain.RunnerTask {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	const limit = 200
	var candidates []taskCandidate
	for bucket := range taskBucketCount {
		rows, err := r.candidates(ctx, `SELECT created_ms,task_id FROM `+r.catalog+
			` WHERE bucket = ? ORDER BY created_ms DESC, task_id DESC LIMIT ?`, bucket, limit)
		if err != nil {
			return nil
		}
		candidates = append(candidates, rows...)
	}
	slices.SortFunc(candidates, func(a, b taskCandidate) int {
		return cmp.Or(cmp.Compare(b.created, a.created), cmp.Compare(b.id, a.id))
	})
	var tasks []domain.RunnerTask
	for _, hint := range candidates {
		row, err := r.readTask(ctx, hint.id, false)
		if err != nil {
			return nil
		}
		if row.version > 0 && row.created == hint.created && row.status != taskPreparing {
			tasks = append(tasks, row.summary())
			if len(tasks) == limit {
				break
			}
		}
	}
	return tasks
}

// walkRunTasks uses the authoritative task row for each by-run candidate.
// A bounded scan that cannot establish completeness fails closed.
func (r *RunnerTasksRepo) walkRunTasks(ctx context.Context, runID string, visit func(scyllaTaskRow) (bool, error)) error {
	if runID == "" {
		return nil
	}
	const limit = 2048
	rows, err := r.candidates(ctx, `SELECT created_ms,task_id FROM `+r.byRun+` WHERE run_id = ? LIMIT ?`, runID, limit+1)
	if err != nil {
		return err
	}
	for _, hint := range rows[:min(len(rows), limit)] {
		row, err := r.readTask(ctx, hint.id, false)
		if err != nil {
			return err
		}
		if row.version > 0 && row.run == runID && row.created == hint.created {
			stop, err := visit(row)
			if stop || err != nil {
				return err
			}
		}
	}
	if len(rows) > limit {
		return errors.New("ScyllaDB by-run task scan reached its candidate bound")
	}
	return nil
}

func (r *RunnerTasksRepo) ActiveRunnerTasksForRun(runID string) ([]domain.RunnerTask, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	var tasks []domain.RunnerTask
	err := r.walkRunTasks(ctx, runID, func(row scyllaTaskRow) (bool, error) {
		if !row.terminal() {
			tasks = append(tasks, row.summary())
		}
		return false, nil
	})
	return tasks, err
}

func (r *RunnerTasksRepo) OutstandingDispatchRunnerWork(runID string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	outstanding := false
	err := r.walkRunTasks(ctx, runID, func(row scyllaTaskRow) (bool, error) {
		outstanding = !row.terminal() || row.leaseExpired
		return outstanding, nil
	})
	return outstanding, err
}

func (r *RunnerTasksRepo) CancelRunnerTask(id string, _ time.Time) error {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	_, err := r.cancelTask(ctx, id, "")
	return err
}

func (r *RunnerTasksRepo) CancelRunnerTasksForRun(runID string, _ time.Time) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	var ids []string
	err := r.walkRunTasks(ctx, runID, func(row scyllaTaskRow) (bool, error) {
		if row.terminal() {
			return false, nil
		}
		changed, err := r.cancelTask(ctx, row.id, row.runner)
		if changed {
			ids = append(ids, row.id)
		}
		return false, err
	})
	return ids, err
}

func (r *RunnerTasksRepo) cancelTask(ctx context.Context, id, targetRunner string) (bool, error) {
	for range taskMutationLimit {
		row, err := r.readTask(ctx, id, false)
		if err != nil || row.version == 0 || targetRunner != "" && row.runner != targetRunner {
			return false, err
		}
		if row.terminal() {
			return false, nil
		}
		var result []byte
		if row.leased() {
			if row.desired == domain.RunnerTaskDesiredCancel {
				return true, nil
			}
			row.desired = domain.RunnerTaskDesiredCancel
			row.updated = max(row.updated, row.now.UnixMilli())
		} else {
			finishTaskRow(&row, domain.RunnerTaskCanceled)
			result = []byte(`{}`)
		}
		updated, err := r.updateTask(ctx, row, noLeaseCondition, result)
		if err != nil {
			return false, err
		}
		if updated {
			_ = r.cleanTaskCandidates(ctx, row)
			return true, nil
		}
	}
	return false, runnertaskstore.ErrTaskConflict
}

func (r *RunnerTasksRepo) ReconcileRevokedRunner(ctx context.Context, id string) error {
	return r.walkQueueCandidates(ctx, id, func(hint taskCandidate) (bool, error) {
		row, err := r.readTask(ctx, hint.id, false)
		if err != nil {
			return false, err
		}
		if matchingQueueCandidate(row, hint, id) && !row.leased() && !row.terminal() {
			_, err = r.cancelTask(ctx, row.id, id)
		}
		return false, err
	})
}

func (r *RunnerTasksRepo) ExpireRunnerTasks(_ time.Time) ([]domain.RunnerTask, error) {
	return r.ExpireRunnerTasksContext(context.Background())
}

func (r *RunnerTasksRepo) ExpireRunnerTasksContext(ctx context.Context) ([]domain.RunnerTask, error) {
	return r.expireRunnerTasks(ctx, nil, "")
}

// ExpireBoundedNativeTasks keeps stale lease recovery available to a guarded
// Worker without publishing, expiring or cleaning unrelated queue entries.
func (r *RunnerTasksRepo) ExpireBoundedNativeTasks(ctx context.Context, runs *RunsRepo) ([]domain.RunnerTask, error) {
	return r.expireBoundedNativeTasks(ctx, runs, "")
}

// ExpirePinnedNativeTasks restricts recovery to the commissioned Run, even
// when another native task has an expired lease on the same Runner.
func (r *RunnerTasksRepo) ExpirePinnedNativeTasks(ctx context.Context, runs *RunsRepo, runID string) ([]domain.RunnerTask, error) {
	if _, err := commandAddress(runID); err != nil {
		return nil, ErrFixedRunAdmissionConflict
	}
	return r.expireBoundedNativeTasks(ctx, runs, runID)
}

func (r *RunnerTasksRepo) expireBoundedNativeTasks(ctx context.Context, runs *RunsRepo, pinnedRunID string) ([]domain.RunnerTask, error) {
	if runs == nil || !runs.fixedAdmission || !runs.nativeScripts || runs.validateNativeCleanupTasks(r) != nil {
		return nil, ErrFixedRunAdmissionConflict
	}
	return r.expireRunnerTasks(ctx, runs, pinnedRunID)
}

func (r *RunnerTasksRepo) expireRunnerTasks(ctx context.Context, bounded *RunsRepo, pinnedRunID string) ([]domain.RunnerTask, error) {
	// Each round advances one bounded page in each active bucket. No
	// heartbeat or terminal history rewrites the expiration directory.
	r.reaper.Lock()
	defer r.reaper.Unlock()
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	const size = 8
	var recovered []domain.RunnerTask
	for range taskBucketCount {
		bucket := r.nextBucket
		r.nextBucket = (r.nextBucket + 1) % taskBucketCount
		iter := r.query(ctx, `SELECT task_id FROM `+r.active+` WHERE bucket = ? AND task_id > ? LIMIT ?`, bucket, r.reapAfter[bucket], size).
			Consistency(gocql.LocalQuorum).Iter()
		var ids []string
		var id string
		for iter.Scan(&id) {
			ids = append(ids, id)
		}
		if err := iter.Close(); err != nil {
			return recovered, err
		}
		for _, id := range ids {
			task, err := r.recoverTask(ctx, id, bounded, pinnedRunID)
			if err != nil {
				return recovered, err
			}
			if task.ID != "" {
				recovered = append(recovered, task)
			}
			r.reapAfter[bucket] = id
		}
		if len(ids) < size {
			r.reapAfter[bucket] = ""
		}
	}
	return recovered, nil
}

// The full command decoder has validated each persisted script or cleanup
// intent. Match immutable input bytes as well as identifiers. A canceled
// lease still needs expiry, so eligibility to start a new task is insufficient.
func boundedNativeTaskMatches(command runCommand, row scyllaTaskRow) bool {
	if command.run.ID != row.run || validateBoundedAdmission(command, row.runner) != nil {
		return false
	}
	if intent := command.nativeScript; intent != nil && intent.TaskID == row.id {
		task, err := intent.task(row.run)
		return err == nil && row.provider == task.Provider && row.node == intent.NodeID && row.runner == intent.RunnerID &&
			row.maxAttempts == fixedNativeScriptAttempt && bytes.Equal(row.input, intent.Input)
	}
	if cleanup := command.workspaceCleanup; cleanup != nil && cleanup.TaskID == row.id {
		task := cleanup.runnerTask()
		input, err := encodeTaskInput(task)
		return err == nil && row.provider == task.Provider && row.node == task.NodeID && row.runner == task.RunnerID &&
			row.maxAttempts == task.MaxAttempts && bytes.Equal(row.input, input)
	}
	return false
}

func (r *RunnerTasksRepo) recoverTask(ctx context.Context, id string, bounded *RunsRepo, pinnedRunID string) (domain.RunnerTask, error) {
	for range taskMutationLimit {
		row, err := r.readTask(ctx, id, bounded != nil)
		if err != nil || row.version == 0 || pinnedRunID != "" && row.run != pinnedRunID {
			return domain.RunnerTask{}, err
		}
		if !row.terminal() && row.status != taskPreparing && (!row.leased() || row.lease > row.now.UnixMilli()) {
			return domain.RunnerTask{}, nil
		}
		if bounded != nil {
			command, found, err := bounded.readFixedRunCommand(ctx, row.run)
			if err != nil || !found || !boundedNativeTaskMatches(command, row) {
				return domain.RunnerTask{}, err
			}
		}
		if row.terminal() {
			return domain.RunnerTask{}, r.cleanTaskCandidates(ctx, row)
		}
		if row.status == taskPreparing {
			err := r.publishTask(ctx, row)
			if errors.Is(err, runnerstore.ErrNotFound) || errors.Is(err, errNativeTaskNotEligible) ||
				errors.Is(err, runnertaskstore.ErrTaskConflict) {
				err = nil
			}
			return domain.RunnerTask{}, err
		}
		enabled, err := r.registry.RunnerQueueState(ctx, row.runner)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		var result []byte
		if row.attempt >= row.maxAttempts || row.desired == domain.RunnerTaskDesiredCancel || !enabled {
			finishTaskRow(&row, domain.RunnerTaskFailed)
			row.leaseExpired = true
			result, err = encodeTaskSnapshot(scyllaTaskResult{Error: runnertaskstore.LeaseExpiredFailure})
			if err != nil {
				return domain.RunnerTask{}, err
			}
		} else {
			row.status, row.owner, row.desired, row.lease = domain.RunnerTaskQueued, "", "", 0
			row.updated = max(row.updated, row.now.UnixMilli())
		}
		applied, err := r.updateTask(ctx, row, expiredLease, result)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		if applied {
			_ = r.cleanTaskCandidates(ctx, row)
			task := row.summary()
			if row.leaseExpired {
				task.Error = runnertaskstore.LeaseExpiredFailure
			}
			return task, nil
		}
	}
	return domain.RunnerTask{}, runnertaskstore.ErrTaskConflict
}
