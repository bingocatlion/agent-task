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
			if err := l.runs.locking(tx).Select("id").Where("id = ?", task.RunnerID).Take(&runner).Error; err != nil {
				return nativeFamilyRunnerTaskConflict(err)
			}
			return l.enqueueFamilyRunnerTask(tx, task)
		}, l.runs.admissionTxOptions()...)
	})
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

func nativeFamilyRunnerTaskConflict(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) || errors.Is(err, gorm.ErrDuplicatedKey) ||
		errors.Is(err, runstore.ErrRunChildConflict) || errors.Is(err, runstore.ErrRunTargetUnavailable) ||
		errors.Is(err, runstore.ErrRunLeaseLost) {
		return runnertaskstore.ErrTaskConflict
	}
	return err
}
