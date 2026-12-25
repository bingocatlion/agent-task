// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
	"gorm.io/gorm"
)

type nativeFamilyRunnerTaskFence struct {
	Owner       string `json:"owner"`
	Generation  int    `json:"generation"`
	NodeAttempt int    `json:"nodeAttempt"`
}

// PutRunnerTask admits a fresh node invocation through the isolated v6
// adapter. The transaction holds the attachment and child lease through
// insertion, so a detached or replaced Worker cannot add work to the queue.
func (l *MySQLNativeFamilyChildLifecycle) PutRunnerTask(task domain.RunnerTask) error {
	if strings.TrimSpace(task.ID) == "" || strings.TrimSpace(task.Provider) == "" ||
		!strings.HasPrefix(task.RunID, runstore.NativeRunnerChildRunPrefix) ||
		task.RunnerID == "" || task.NodeID == "" || strings.TrimSpace(task.ExecutionLeaseOwner) == "" ||
		task.ExecutionLeaseGeneration <= 0 || task.ExecutionNodeAttempt <= 0 ||
		task.Invocation == nil || task.Invocation.RunID != task.RunID || task.Invocation.NodeID != task.NodeID ||
		task.Action != "" || (task.Status != "" && task.Status != domain.RunnerTaskQueued) ||
		task.Attempt != 0 || task.LeaseOwner != "" || task.LeaseUntil != nil || task.DesiredState != "" ||
		task.StartedAt != nil || task.CompletedAt != nil || task.ExitCode != nil ||
		task.Result != "" || task.Error != "" || len(task.Artifacts) != 0 || task.Outputs != nil {
		return runnertaskstore.ErrTaskConflict
	}

	now := time.Now().UTC()
	if task.CreatedAt.IsZero() {
		task.CreatedAt = now
	}
	task.UpdatedAt, task.Status, task.MaxAttempts = now, domain.RunnerTaskQueued, max(1, task.MaxAttempts)
	ctx := context.Background()
	return RetryDeadlock(func() error {
		return l.runs.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := l.lockFamilyRunnerTaskAuthority(ctx, tx, task); err != nil {
				return err
			}
			return l.enqueueFamilyRunnerTask(tx, task)
		}, l.runs.admissionTxOptions()...)
	})
}

func (l *MySQLNativeFamilyChildLifecycle) lockFamilyRunnerTaskAuthority(ctx context.Context, tx *gorm.DB, task domain.RunnerTask) error {
	if task.ExecutionLeaseOwner == "" || task.ExecutionLeaseGeneration <= 0 || task.ExecutionNodeAttempt <= 0 ||
		task.Invocation == nil || task.Invocation.RunID != task.RunID || task.Invocation.NodeID != task.NodeID {
		return runnertaskstore.ErrTaskConflict
	}
	lineage, err := l.lockFamilyLineage(ctx, tx, task.RunID, task.ExecutionLeaseOwner, task.ExecutionLeaseGeneration)
	if err != nil {
		return nativeFamilyRunnerTaskConflict(err)
	}
	child := lineage[len(lineage)-1]
	if len(lineage) < 2 || child.Status != "running" || child.ExecutionContext.ExecutionRunnerID != task.RunnerID ||
		strings.ContainsAny(lineage[0].ID, "/\\") || task.Workspace != "runs/"+lineage[0].ID+"/workspace" {
		return runnertaskstore.ErrTaskConflict
	}
	node, err := l.readFamilyNode(tx, child.ID, task.NodeID)
	if err != nil {
		return nativeFamilyRunnerTaskConflict(err)
	}
	if node.Attempt != task.ExecutionNodeAttempt || (node.Status != "running" && node.Status != "pending_input") {
		return runnertaskstore.ErrTaskConflict
	}
	var runner runnerRow
	return nativeFamilyRunnerTaskConflict(mysqlNativeFamilyReadLock(tx).Select("id").Where("id = ?", task.RunnerID).Take(&runner).Error)
}

func (l *MySQLNativeFamilyChildLifecycle) enqueueFamilyRunnerTask(tx *gorm.DB, task domain.RunnerTask) error {
	var row runnerTaskRow
	err := l.runs.locking(tx).Where("id = ?", task.ID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nativeFamilyRunnerTaskConflict(tx.Table("runner_tasks").Create(runnerTaskRowValues(task)).Error)
	}
	if err != nil {
		return err
	}
	// An exact replay can observe a claim or outcome, and must never reset it.
	existing := runnerTaskFromRow(row)
	existing.StartedAt, existing.CompletedAt, existing.ExitCode = nil, nil, nil
	existing.Result, existing.Error, existing.Artifacts, existing.Outputs = "", "", nil, nil
	if existing.RunnerID != task.RunnerID || existing.Provider != task.Provider || existing.MaxAttempts != task.MaxAttempts ||
		!bytes.Equal(runnerTaskPayloadBytes(existing), runnerTaskPayloadBytes(task)) {
		return runnertaskstore.ErrTaskConflict
	}
	return nil
}

// ClaimRunnerTask only scans invocations admitted by the verified v6 adapter.
// Recheck the original Worker authority before acquiring the independent
// Runner lease. A stale entry cannot hide subsequent eligible work.
func (l *MySQLNativeFamilyChildLifecycle) ClaimRunnerTask(runnerID string, providers []string, now time.Time, ttl time.Duration, allowReclaimed bool) (domain.RunnerTask, bool, error) {
	allowed := runnerClaimProviders(providers)
	if strings.TrimSpace(runnerID) == "" || len(allowed) == 0 || ttl <= 0 {
		return domain.RunnerTask{}, false, nil
	}
	return l.selectRunnerTask(runnerID, allowed, now, ttl, allowReclaimed, false)
}

// A zero TTL checks eligibility without leasing the row. Including root tasks
// keeps the same queue order and project scope across both kinds of work.
func (l *MySQLNativeFamilyChildLifecycle) selectRunnerTask(runnerID string, providers []string, now time.Time, ttl time.Duration, allowReclaimed, includeRoots bool) (domain.RunnerTask, bool, error) {
	var empty domain.RunnerTask
	ctx := context.Background()
	scope := func(db *gorm.DB) *gorm.DB {
		query := queuedRunnerTasks(db, runnerID, providers, allowReclaimed).Where("runner_id = ? AND created_at IS NOT NULL", runnerID)
		if !includeRoots {
			return query.Where("JSON_EXTRACT(payload, '$.sqlNativeFamilyFence') IS NOT NULL")
		}
		return query.Where(`EXISTS (SELECT 1 FROM runs WHERE
			CAST(runs.id AS BINARY)=CAST(JSON_UNQUOTE(JSON_EXTRACT(runner_tasks.payload, '$.runId')) AS BINARY)
			AND CAST(runs.quota_project_id AS BINARY)=CAST(? AS BINARY))`, l.proof.ProjectID)
	}
	const batchSize = 16
	var cursor runnerTaskRow
	for {
		query := scope(l.runs.DB.WithContext(ctx)).Select("id", "runner_id", "created_at", "payload").Order("created_at, id").Limit(batchSize)
		if cursor.Created != nil {
			query = query.Where("(created_at > ? OR (created_at = ? AND id > ?))", cursor.Created, cursor.Created, cursor.ID)
		}
		var rows []runnerTaskRow
		if err := query.Find(&rows).Error; err != nil {
			return empty, false, err
		}
		for _, row := range rows {
			task, claimed, err := l.claimFamilyRunnerTask(ctx, scope, row, now, ttl)
			if err != nil || claimed {
				return task, claimed, err
			}
		}
		if len(rows) < batchSize {
			return empty, false, nil
		}
		cursor = rows[len(rows)-1]
	}
}

func (l *MySQLNativeFamilyChildLifecycle) claimFamilyRunnerTask(ctx context.Context, scope func(*gorm.DB) *gorm.DB, queued runnerTaskRow, now time.Time, ttl time.Duration) (domain.RunnerTask, bool, error) {
	var claimed domain.RunnerTask
	err := RetryDeadlock(func() error {
		claimed = domain.RunnerTask{}
		return l.runs.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			task := runnerTaskFromRow(queued)
			if task.RunID == "" {
				return runnertaskstore.ErrTaskConflict
			}
			if strings.HasPrefix(task.RunID, runstore.NativeRunnerChildRunPrefix) || task.ExecutionLeaseOwner != "" {
				if err := l.lockFamilyRunnerTaskAuthority(ctx, tx, task); err != nil {
					return err
				}
			}
			var row runnerTaskRow
			if err := scope(l.runs.locking(tx)).Where("id = ?", queued.ID).Take(&row).Error; err != nil {
				return err
			}
			if !bytes.Equal(queued.Payload, row.Payload) {
				return runnertaskstore.ErrTaskConflict
			}
			if ttl == 0 {
				return nil
			}
			until := now.Add(ttl)
			if err := tx.Model(&runnerTaskRow{}).Where("id = ?", row.ID).Updates(map[string]any{
				"status": domain.RunnerTaskLeased, "lease_owner": row.RunnerID, "lease_until": until,
				"attempt": row.Attempt + 1, "desired_state": "", "updated_at": now,
			}).Error; err != nil {
				return err
			}
			row.Status, row.LeaseOwner, row.LeaseUntil = domain.RunnerTaskLeased, row.RunnerID, &until
			row.Attempt, row.DesiredState, row.Updated = row.Attempt+1, "", &now
			claimed = runnerTaskFromRow(row)
			claimed.ExecutionLeaseOwner, claimed.ExecutionLeaseGeneration, claimed.ExecutionNodeAttempt = "", 0, 0
			return nil
		}, l.runs.admissionTxOptions()...)
	})
	if err = nativeFamilyRunnerTaskConflict(err); err != nil {
		if errors.Is(err, runnertaskstore.ErrTaskConflict) {
			return domain.RunnerTask{}, false, nil
		}
		return domain.RunnerTask{}, false, err
	}
	return claimed, true, nil
}

func nativeFamilyRunnerTaskConflict(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) || errors.Is(err, gorm.ErrDuplicatedKey) ||
		errors.Is(err, runstore.ErrRunChildConflict) || errors.Is(err, runstore.ErrRunTargetUnavailable) ||
		errors.Is(err, runstore.ErrRunLeaseLost) {
		return runnertaskstore.ErrTaskConflict
	}
	return err
}
