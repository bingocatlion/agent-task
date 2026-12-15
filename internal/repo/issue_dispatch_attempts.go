// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"gorm.io/gorm"
)

const (
	dispatchReserved  = "reserved"
	dispatchStarted   = "started"
	dispatchFailed    = "failed"
	dispatchReleased  = "released"
	dispatchAbandoned = "abandoned"
)

type issueDispatchAttemptRow struct {
	TaskID        string `gorm:"column:task_id;size:64;primaryKey"`
	Generation    int64  `gorm:"column:generation;primaryKey;autoIncrement:false"`
	IssueID       string `gorm:"column:issue_id;size:64;not null;index:idx_issue_dispatch_attempts_issue_sequence,priority:1"`
	IssueSequence int64  `gorm:"column:issue_sequence;not null;index:idx_issue_dispatch_attempts_issue_sequence,priority:2"`
	ProjectID     string `gorm:"column:project_id;size:64;not null"`
	WorkflowID    string `gorm:"column:workflow_id;size:64;not null"`
	State         string `gorm:"column:state;size:16;not null"`
	RunID         string `gorm:"column:run_id;size:64;not null"`
	ActorID       int64  `gorm:"column:actor_id;not null"`
	Reason        string `gorm:"column:reason;type:text;not null"`
	FinishedAt    string `gorm:"column:finished_at;size:40;not null"`
	Reservation   []byte `gorm:"column:reservation;type:json;not null"`
}

func (issueDispatchAttemptRow) TableName() string { return "issue_dispatch_attempts" }

var (
	_ issuestore.DispatchAttemptReserver        = (*IssuesRepo)(nil)
	_ issuestore.DispatchAttemptFailureRecorder = (*IssuesRepo)(nil)
)

func dispatchAttemptConflict() error {
	return apperr.New(apperr.Conflict, "需求的派发预约代次或状态已变化")
}

func latestIssueDispatchAttempt(tx *gorm.DB, taskID string) (issueDispatchAttemptRow, bool, error) {
	var attempt issueDispatchAttemptRow
	err := tx.Where("task_id = ?", taskID).Order("generation DESC").Take(&attempt).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return attempt, false, nil
	}
	return attempt, err == nil, err
}

func (r *IssuesRepo) lockDispatchIssue(tx *gorm.DB, projectID, issueID string) error {
	if err := r.lockProjectForWork(tx, projectID); err != nil {
		return err
	}
	actual, err := r.lockIssueProjectScope(tx, issueID)
	if err != nil {
		return err
	}
	if actual != projectID {
		return issuestore.ErrIssueScopeChanged
	}
	return nil
}

func (r *IssuesRepo) ReserveIssueDispatchAttempt(ctx context.Context, task domain.Task, projectID string) (domain.Task, bool, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" || task.ID == "" || task.IssueID == "" || task.WorkflowID == "" || task.Status != "queued" || task.RunID != "" || task.DispatchGeneration != 0 {
		return domain.Task{}, false, apperr.New(apperr.Invalid, "派发需要待预约的需求、任务和工作流")
	}
	var result domain.Task
	var accepted bool
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := r.lockDispatchIssue(tx, projectID, task.IssueID); err != nil {
			return err
		}
		current, found, err := lockIssueDispatchTask(tx, r.tasks, task.IssueID, task.ID)
		if err != nil {
			return err
		}
		attempt, haveAttempt, err := latestIssueDispatchAttempt(tx, task.ID)
		if err != nil {
			return err
		}
		if found && !issuestore.IsAbandonedDispatch(current) {
			result = current
			return nil
		}
		if found || haveAttempt {
			if !found || !haveAttempt || current.WorkflowID != task.WorkflowID || current.DispatchGeneration != attempt.Generation ||
				attempt.TaskID != task.ID || attempt.IssueID != task.IssueID || attempt.ProjectID != projectID || attempt.WorkflowID != task.WorkflowID ||
				(attempt.State != dispatchAbandoned && attempt.State != dispatchReleased) || attempt.Generation == math.MaxInt64 {
				return dispatchAttemptConflict()
			}
			task.DispatchGeneration = attempt.Generation
		}
		task.DispatchGeneration++
		now := time.Now().UTC()
		task.DispatchReservedAt = &now
		var sequence int64
		if err := tx.Model(&issueDispatchAttemptRow{}).Where("issue_id = ?", task.IssueID).
			Select("COALESCE(MAX(issue_sequence), 0)").Scan(&sequence).Error; err != nil {
			return err
		}
		if sequence == math.MaxInt64 {
			return dispatchAttemptConflict()
		}
		if found {
			task.CreatedAt, task.UpdatedAt = current.CreatedAt, now
			if err = replaceUnboundDispatchTask(tx, current, task); err != nil {
				return err
			}
			result = task
		} else {
			var inserted bool
			result, inserted, err = r.tasks.createTask(tx, task)
			if err != nil || !inserted {
				return err
			}
		}
		row := issueDispatchAttemptRow{TaskID: task.ID, Generation: task.DispatchGeneration, IssueID: task.IssueID,
			IssueSequence: sequence + 1, ProjectID: projectID, WorkflowID: task.WorkflowID, State: dispatchReserved, Reservation: mustJSON(result)}
		if err := tx.Create(&row).Error; err != nil {
			return err
		}
		accepted = true
		return nil
	}, r.admissionTxOptions()...)
	if err != nil {
		return domain.Task{}, false, err
	}
	return result, accepted, nil
}

func (r *IssuesRepo) lockIssueDispatchAttempt(tx *gorm.DB, projectID, issueID, taskID, workflowID string, generation int64) (domain.Task, error) {
	if generation <= 0 {
		return domain.Task{}, dispatchAttemptConflict()
	}
	if err := r.lockDispatchIssue(tx, projectID, issueID); err != nil {
		return domain.Task{}, err
	}
	task, found, err := lockIssueDispatchTask(tx, r.tasks, issueID, taskID)
	if err != nil {
		return domain.Task{}, err
	}
	if !found || task.DispatchGeneration != generation || task.WorkflowID != workflowID || task.Status != "queued" || task.RunID != "" {
		return domain.Task{}, dispatchAttemptConflict()
	}
	attempt, found, err := latestIssueDispatchAttempt(tx, taskID)
	if err != nil {
		return domain.Task{}, err
	}
	if !found || attempt.TaskID != taskID || attempt.Generation != generation || attempt.ProjectID != projectID ||
		attempt.IssueID != issueID || attempt.WorkflowID != workflowID || attempt.State != dispatchReserved {
		return domain.Task{}, dispatchAttemptConflict()
	}
	return task, nil
}

// guardLegacyIssueDispatchAttempt runs for generationless Run creation. A
// durable attempt, even an abandoned generation zero, requires a generation.
func (r *IssuesRepo) guardLegacyIssueDispatchAttempt(tx *gorm.DB, _ string, issueID, taskID string) error {
	if taskID == "" {
		return nil
	}
	var row taskRow
	err := tx.Select("issue_id").Where("id = ?", taskID).Take(&row).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	// The Task owns the legacy scope when it exists. Older imported Runs may
	// have missing or inconsistent scope stamps and remain readable.
	if row.IssueID != "" {
		issueID = row.IssueID
	}
	if issueID != "" {
		scopes, err := r.issueProjectIDs(tx, []string{issueID})
		if err != nil {
			return err
		}
		projectID := scopes[issueID]
		if projectID != "" {
			if err := r.projects.lockProjectInTx(tx, projectID); err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
		}
		current, err := r.lockIssueProjectScope(tx, issueID)
		if err != nil && !errors.Is(err, issuestore.ErrIssueNotFound) {
			return err
		}
		if err == nil && current != projectID {
			return issuestore.ErrIssueScopeChanged
		}
	}
	row = taskRow{}
	err = r.tasks.locking(tx).Select("id", "issue_id", "payload").Where("id = ?", taskID).Take(&row).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	if err == nil {
		var task domain.Task
		if err := jsonUnmarshal(row.Payload, &task); err != nil {
			return err
		}
		if row.ID != taskID || row.IssueID != issueID || task.DispatchGeneration != 0 || issuestore.IsAbandonedDispatch(task) {
			return dispatchAttemptConflict()
		}
	}
	_, found, err := latestIssueDispatchAttempt(tx, taskID)
	if found {
		return dispatchAttemptConflict()
	}
	return err
}

// startIssueDispatchAttempt publishes the first link, admission state and
// latest Issue changes with the caller's initial Run insert.
func (r *IssuesRepo) startIssueDispatchAttempt(tx *gorm.DB, task domain.Task, run domain.Run) error {
	status := issuestore.TaskStatusFromRun(run.Status)
	if task.DispatchGeneration <= 0 || run.IssueDispatchGeneration != task.DispatchGeneration ||
		run.ID == "" || run.ExecutionContext.IssueID != task.IssueID || run.ExecutionContext.TaskID != task.ID ||
		run.WorkflowID != task.WorkflowID || status == "" {
		return dispatchAttemptConflict()
	}
	after := task
	after.RunID, after.Status, after.Repository, after.UpdatedAt = run.ID, status, run.Repository, time.Now().UTC()
	if err := replaceUnboundDispatchTask(tx, task, after); err != nil {
		return err
	}
	if err := finishIssueDispatchAttempt(tx, task, dispatchStarted, run.ID, 0, "", after.UpdatedAt); err != nil {
		return err
	}
	return r.publishDispatchIssue(tx, after, true)
}

func (r *IssuesRepo) RecordIssueDispatchFailure(ctx context.Context, request domain.Task, projectID string, release bool) error {
	projectID = strings.TrimSpace(projectID)
	return r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		task, err := r.lockIssueDispatchAttempt(tx, projectID, request.IssueID, request.ID, request.WorkflowID, request.DispatchGeneration)
		if err != nil {
			return err
		}
		state, status := dispatchFailed, "failed"
		if release {
			state, status = dispatchReleased, issuestore.TaskStatusDispatchAbandoned
		}
		after := task
		after.Status, after.UpdatedAt = status, time.Now().UTC()
		if err := replaceUnboundDispatchTask(tx, task, after); err != nil {
			return err
		}
		if err := finishIssueDispatchAttempt(tx, task, state, "", 0, "", after.UpdatedAt); err != nil {
			return err
		}
		if release {
			return r.clearAbandonedDispatchIssue(tx, task)
		}
		return r.publishDispatchIssue(tx, after, false)
	}, r.admissionTxOptions()...)
}

func finishIssueDispatchAttempt(tx *gorm.DB, task domain.Task, state, runID string, actorID int64, reason string, at time.Time) error {
	result := tx.Model(&issueDispatchAttemptRow{}).Where("task_id = ? AND generation = ? AND state = ?", task.ID, task.DispatchGeneration, dispatchReserved).
		Updates(map[string]any{"state": state, "run_id": runID, "actor_id": actorID, "reason": reason, "finished_at": at.Format(time.RFC3339Nano)})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return dispatchAttemptConflict()
	}
	return nil
}

func replaceUnboundDispatchTask(tx *gorm.DB, before, after domain.Task) error {
	result := tx.Model(&taskRow{}).Where("id = ? AND issue_id = ? AND status = ? AND COALESCE(run_id, '') = ''", before.ID, before.IssueID, before.Status).
		Updates(map[string]any{"run_id": after.RunID, "status": after.Status, "payload": mustJSON(after),
			"created_at": timePtr(after.CreatedAt), "updated_at": timePtr(after.UpdatedAt)})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return dispatchAttemptConflict()
	}
	return nil
}

func (r *IssuesRepo) publishDispatchIssue(tx *gorm.DB, task domain.Task, started bool) error {
	attempt, found, err := latestIssueDispatchAttempt(tx, task.ID)
	if err != nil {
		return err
	}
	if !found || attempt.Generation != task.DispatchGeneration {
		return dispatchAttemptConflict()
	}
	var newer int64
	if err := tx.Model(&issueDispatchAttemptRow{}).Where("issue_id = ? AND issue_sequence > ? AND state IN ?",
		task.IssueID, attempt.IssueSequence, []string{dispatchReserved, dispatchStarted, dispatchFailed}).Count(&newer).Error; err != nil || newer != 0 {
		return err
	}
	var row issueRow
	if err := tx.Where("id = ?", task.IssueID).Take(&row).Error; err != nil {
		return err
	}
	issue, err := row.toIssue()
	if err != nil || issue.Status == "closed" || issue.Status == "done" || issue.TrackerClosed() || issue.DeliveryLocked() {
		return err
	}
	issue.LatestTaskID = task.ID
	issue.Status = issuestore.IssueStatusFromLatestTask(issue, task.Status)
	if started {
		if task.Status == "queued" {
			issue.Status = "in_progress"
		}
		if issue.WithoutSOP() {
			issue.SOPMode, issue.AutomationState = domain.IssueSOPUse, "eligible"
		}
		if len(issue.SOPBindings) > 1 {
			if strings.TrimSpace(issue.WorkflowID) == "" {
				issue.WorkflowID = task.WorkflowID
			}
		} else {
			alreadyStarted, err := r.issueDispatchWorkflowUsed(tx, issue.ID, issue.WorkflowID, task.WorkflowID)
			if err != nil {
				return err
			}
			if !alreadyStarted {
				issue.WorkflowID = task.WorkflowID
				if len(issue.SOPBindings) == 1 {
					issue.SOPBindings[0].WorkflowID = task.WorkflowID
				}
			}
		}
	}
	issue.UpdatedAt = time.Now().UTC()
	return tx.Model(&issueRow{}).Where("id = ?", issue.ID).Updates(issueValues(issue)).Error
}

func (r *IssuesRepo) issueDispatchWorkflowUsed(tx *gorm.DB, issueID, previous, current string) (bool, error) {
	if strings.TrimSpace(previous) == "" || previous == current {
		return false, nil
	}
	var rows []taskRow
	if err := tx.Select("payload").Where("issue_id = ?", issueID).Find(&rows).Error; err != nil {
		return false, err
	}
	for _, row := range rows {
		var task domain.Task
		if err := jsonUnmarshal(row.Payload, &task); err != nil {
			return false, err
		}
		if !issuestore.IsAbandonedDispatch(task) && (task.WorkflowID == "" || task.WorkflowID == previous) {
			return true, nil
		}
	}
	return false, nil
}

func (r *IssuesRepo) clearAbandonedDispatchIssue(tx *gorm.DB, task domain.Task) error {
	var row issueRow
	if err := tx.Where("id = ?", task.IssueID).Take(&row).Error; err != nil {
		return err
	}
	issue, err := row.toIssue()
	if err != nil || issue.LatestTaskID != task.ID {
		return err
	}
	var remaining int64
	if err := tx.Model(&taskRow{}).Where("issue_id = ? AND (COALESCE(status, '') <> ? OR COALESCE(run_id, '') <> '')",
		task.IssueID, issuestore.TaskStatusDispatchAbandoned).Count(&remaining).Error; err != nil {
		return err
	}
	issue.LatestTaskID = ""
	if remaining == 0 && issue.Status == "in_progress" && !issue.TrackerClosed() && !issue.DeliveryLocked() {
		issue.Status = "todo"
	}
	issue.UpdatedAt = time.Now().UTC()
	return tx.Model(&issueRow{}).Where("id = ?", issue.ID).Updates(issueValues(issue)).Error
}
