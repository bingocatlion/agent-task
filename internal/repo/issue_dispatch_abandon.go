// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/issuestore"
	"gorm.io/gorm"
)

func (c *sqlIssueDispatchReservationRecovery) AbandonIssueDispatchReservation(ctx context.Context, req issuestore.DispatchReservationAbandonRequest) (issuestore.DispatchReservationAbandonReceipt, error) {
	req.ProjectID, req.IssueID, req.TaskID = strings.TrimSpace(req.ProjectID), strings.TrimSpace(req.IssueID), strings.TrimSpace(req.TaskID)
	req.Reason = strings.TrimSpace(req.Reason)
	if req.ProjectID == "" || req.IssueID == "" || req.TaskID == "" || req.ActorID <= 0 ||
		req.ExpectedGeneration < 0 || req.Reason == "" || len(req.Reason) > 1024 {
		return issuestore.DispatchReservationAbandonReceipt{}, apperr.New(apperr.Invalid, "放弃派发需要需求、任务、预约代次和 1024 字节以内的说明")
	}
	if req.ExpectedGeneration == 0 && !req.LegacyWritersDrained {
		return issuestore.DispatchReservationAbandonReceipt{}, apperr.New(apperr.Conflict, "放弃旧预约前必须确认旧版派发写入进程已退出")
	}
	var receipt issuestore.DispatchReservationAbandonReceipt
	err := c.projects.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := c.authorizeRecovery(tx, req.DispatchReservationRecoveryRequest); err != nil {
			return err
		}
		task, err := c.lockTask(tx, req.IssueID, req.TaskID)
		if err != nil {
			return err
		}
		var recorded issueDispatchAttemptRow
		err = tx.Where("task_id = ? AND generation = ?", req.TaskID, req.ExpectedGeneration).Take(&recorded).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		found := err == nil
		if found && (recorded.TaskID != req.TaskID || recorded.ProjectID != req.ProjectID ||
			recorded.IssueID != req.IssueID || recorded.WorkflowID != task.WorkflowID) {
			return dispatchAttemptConflict()
		}
		if found && recorded.State == dispatchAbandoned {
			if recorded.ActorID != req.ActorID || recorded.Reason != req.Reason {
				return dispatchAttemptConflict()
			}
			at, err := time.Parse(time.RFC3339Nano, recorded.FinishedAt)
			if err != nil {
				return err
			}
			receipt = dispatchAbandonReceipt(req, recorded.WorkflowID, at)
			return nil
		}
		if task.DispatchGeneration != req.ExpectedGeneration || task.Status != "queued" || task.RunID != "" ||
			(req.ExpectedGeneration > 0 && (!found || recorded.State != dispatchReserved)) || (req.ExpectedGeneration == 0 && found) {
			return dispatchAttemptConflict()
		}
		// A surviving child also proves the dispatch started, even if the
		// original root was deleted by older software.
		var candidates []string
		err = tx.Model(&runRow{}).Where(c.runs.sqlExecutionContextJSONText("taskId")+" = ?", task.ID).
			Limit(1).Pluck("id", &candidates).Error
		if err != nil {
			return err
		}
		if len(candidates) != 0 {
			return apperr.New(apperr.Conflict, "已有原始运行记录，请恢复任务关联")
		}
		now := time.Now().UTC()
		if req.ExpectedGeneration == 0 {
			// Legacy reservations have no ledger entry. Record the operator
			// attestation and retire generation zero in the same transaction.
			recorded = issueDispatchAttemptRow{TaskID: task.ID, IssueID: task.IssueID, ProjectID: req.ProjectID,
				WorkflowID: task.WorkflowID, State: dispatchAbandoned, ActorID: req.ActorID, Reason: req.Reason,
				FinishedAt: now.Format(time.RFC3339Nano), Reservation: mustJSON(task)}
			if err := tx.Create(&recorded).Error; err != nil {
				return err
			}
		} else if err := finishIssueDispatchAttempt(tx, task, dispatchAbandoned, "", req.ActorID, req.Reason, now); err != nil {
			return err
		}
		after := task
		after.Status, after.UpdatedAt = issuestore.TaskStatusDispatchAbandoned, now
		if err := replaceUnboundDispatchTask(tx, task, after); err != nil {
			return err
		}
		if err := c.issues.clearAbandonedDispatchIssue(tx, task); err != nil {
			return err
		}
		receipt = dispatchAbandonReceipt(req, task.WorkflowID, now)
		return nil
	}, c.projects.admissionTxOptions()...)
	if err != nil {
		return issuestore.DispatchReservationAbandonReceipt{}, err
	}
	return receipt, nil
}

func dispatchAbandonReceipt(req issuestore.DispatchReservationAbandonRequest, workflowID string, at time.Time) issuestore.DispatchReservationAbandonReceipt {
	return issuestore.DispatchReservationAbandonReceipt{ProjectID: req.ProjectID, IssueID: req.IssueID, TaskID: req.TaskID,
		WorkflowID: workflowID, Generation: req.ExpectedGeneration, ActorID: req.ActorID, Reason: req.Reason, AbandonedAt: at}
}
