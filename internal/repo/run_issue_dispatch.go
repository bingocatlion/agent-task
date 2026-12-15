// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"

	"gorm.io/gorm"
)

func hasIssueDispatchTask(run domain.Run) bool {
	return isTopLevelSOP(run) && run.ExecutionContext.Purpose == "" && run.ExecutionContext.TaskID != ""
}

func inconsistentIssueDispatchRun() error {
	return apperr.New(apperr.Conflict, "派发预约不能用于此运行")
}

// CheckIssueDispatchRunReservation rejects a stale explicit start before any
// sandbox or branch preparation. The insert still checks the reservation
// under the same locks it holds through the commit.
func (r *RunsRepo) CheckIssueDispatchRunReservation(ctx context.Context, run domain.Run) error {
	if run.IssueDispatchGeneration <= 0 {
		return inconsistentIssueDispatchRun()
	}
	return r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		_, err := r.lockInitialIssueDispatch(tx, run)
		return err
	}, r.admissionTxOptions()...)
}

// lockInitialIssueDispatch takes the project, Issue and Task locks before
// inserting Run state. Existing Run updates never consume a reservation.
func (r *RunsRepo) lockInitialIssueDispatch(tx *gorm.DB, run domain.Run) (domain.Task, error) {
	ec := run.ExecutionContext
	if !hasIssueDispatchTask(run) {
		if run.IssueDispatchGeneration != 0 {
			return domain.Task{}, inconsistentIssueDispatchRun()
		}
		return domain.Task{}, nil
	}
	if run.IssueDispatchGeneration == 0 {
		return domain.Task{}, r.issues.guardLegacyIssueDispatchAttempt(tx, ec.ProjectID, ec.IssueID, ec.TaskID)
	}
	if run.IssueDispatchGeneration < 0 || ec.ProjectID == "" || ec.IssueID == "" || run.WorkflowID == "" ||
		(run.Status != "" && run.Status != "running" && run.Status != "queued") {
		return domain.Task{}, inconsistentIssueDispatchRun()
	}
	task, err := r.issues.lockIssueDispatchAttempt(tx, ec.ProjectID, ec.IssueID, ec.TaskID, run.WorkflowID, run.IssueDispatchGeneration)
	if err != nil {
		return domain.Task{}, err
	}
	if task.ID != ec.TaskID || task.DispatchGeneration != run.IssueDispatchGeneration {
		return domain.Task{}, inconsistentIssueDispatchRun()
	}
	return task, nil
}
