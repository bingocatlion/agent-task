// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"gorm.io/gorm"
)

type sqlIssueDispatchReservationRecovery struct {
	projects *ProjectsRepo
	issues   *IssuesRepo
	runs     *RunsRepo
}

var (
	_ issuestore.DispatchReservationRecovery  = (*sqlIssueDispatchReservationRecovery)(nil)
	_ issuestore.DispatchReservationLinker    = (*sqlIssueDispatchReservationRecovery)(nil)
	_ issuestore.DispatchReservationAbandoner = (*sqlIssueDispatchReservationRecovery)(nil)
)

// NewSQLIssueDispatchReservationRecovery requires the same selected database
// handle for every domain participating in both commands.
func NewSQLIssueDispatchReservationRecovery(projects *ProjectsRepo, issues *IssuesRepo, runs *RunsRepo) (issuestore.DispatchReservationRecovery, bool) {
	if projects == nil || issues == nil || runs == nil || issues.tasks == nil ||
		projects.DB == nil || projects.DB != issues.DB || projects.DB != runs.DB || projects.DB != issues.tasks.DB {
		return nil, false
	}
	return &sqlIssueDispatchReservationRecovery{projects: projects, issues: issues, runs: runs}, true
}

func (c *sqlIssueDispatchReservationRecovery) RecoverIssueDispatchReservation(ctx context.Context, req issuestore.DispatchReservationRecoveryRequest) (domain.Task, error) {
	req.ProjectID, req.IssueID, req.TaskID = strings.TrimSpace(req.ProjectID), strings.TrimSpace(req.IssueID), strings.TrimSpace(req.TaskID)
	if req.ProjectID == "" || req.IssueID == "" || req.TaskID == "" {
		return domain.Task{}, apperr.New(apperr.Invalid, "恢复派发需要项目、需求和任务编号")
	}
	var result domain.Task
	err := c.projects.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := c.authorizeRecovery(tx, req); err != nil {
			return err
		}
		task, err := c.lockTask(tx, req.IssueID, req.TaskID)
		if err != nil {
			return err
		}
		if task.RunID == "" && task.Status != "queued" {
			return apperr.New(apperr.Conflict, "只有尚未关联运行的排队任务可以恢复派发")
		}
		candidates, err := c.originalRunIDs(tx, task.ID)
		if err != nil {
			return err
		}
		if len(candidates) != 1 {
			return apperr.New(apperr.Conflict, "找不到唯一已提交的原始运行，无法恢复派发")
		}
		run, err := c.lockRunForLink(tx, candidates[0])
		if err != nil {
			return err
		}
		result, err = c.bindTask(tx, task, run, req.ProjectID)
		return err
	}, c.projects.admissionTxOptions()...)
	if err != nil {
		return domain.Task{}, err
	}
	return result, nil
}

func (c *sqlIssueDispatchReservationRecovery) authorizeRecovery(tx *gorm.DB, req issuestore.DispatchReservationRecoveryRequest) error {
	err := c.projects.lockProjectInTx(tx, req.ProjectID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return apperr.New(apperr.NotFound, "项目不存在")
	}
	if err != nil {
		return err
	}
	project, err := c.projects.projectWithMembersInTx(tx, req.ProjectID)
	if err != nil {
		return err
	}
	if !req.MayRecoverAnyProject && (req.ActorID <= 0 || req.ActorID != project.OwnerID) {
		return apperr.New(apperr.Forbidden, "只有项目 Owner 或平台管理员可以恢复需求派发")
	}
	projectID, err := c.issues.lockIssueProjectScope(tx, req.IssueID)
	if errors.Is(err, issuestore.ErrIssueNotFound) || (err == nil && projectID != req.ProjectID) {
		return apperr.New(apperr.NotFound, "项目下不存在此需求")
	}
	return err
}

func (c *sqlIssueDispatchReservationRecovery) LinkIssueDispatchReservation(ctx context.Context, request domain.Task, projectID string) (domain.Task, error) {
	if request.ID == "" || request.IssueID == "" || request.RunID == "" {
		return domain.Task{}, apperr.New(apperr.Invalid, "关联派发需要需求、任务和运行编号")
	}
	projectID = strings.TrimSpace(projectID)
	var result domain.Task
	err := c.issues.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if projectID != "" {
			if err := c.projects.lockProjectInTx(tx, projectID); !errors.Is(err, gorm.ErrRecordNotFound) && err != nil {
				return err
			}
		}
		currentProjectID, err := c.issues.lockIssueProjectScope(tx, request.IssueID)
		if errors.Is(err, issuestore.ErrIssueNotFound) {
			return apperr.New(apperr.NotFound, "需求不存在")
		}
		if err != nil {
			return err
		}
		if currentProjectID != projectID {
			return apperr.New(apperr.Conflict, "需求归属已变化，无法关联原始派发")
		}
		task, err := c.lockTask(tx, request.IssueID, request.ID)
		if err != nil {
			return err
		}
		if task.WorkflowID != request.WorkflowID || (task.RunID != "" && task.RunID != request.RunID) {
			return apperr.New(apperr.Conflict, "需求的派发预约已变化")
		}
		if task.RunID == "" && task.Status != "queued" && task.Status != "running" {
			return apperr.New(apperr.Conflict, "需求的派发预约已结束")
		}
		run, err := c.lockRunForLink(tx, request.RunID)
		if err != nil {
			return err
		}
		result, err = c.bindTask(tx, task, run, projectID)
		return err
	}, c.issues.admissionTxOptions()...)
	if err != nil {
		return domain.Task{}, err
	}
	return result, nil
}

func (c *sqlIssueDispatchReservationRecovery) lockTask(tx *gorm.DB, issueID, taskID string) (domain.Task, error) {
	task, found, err := lockIssueDispatchTask(tx, c.issues.tasks, issueID, taskID)
	if err != nil {
		return domain.Task{}, err
	}
	if !found {
		return domain.Task{}, apperr.New(apperr.NotFound, "需求下不存在此派发预约")
	}
	return task, nil
}

func lockIssueDispatchTask(tx *gorm.DB, tasks *TasksRepo, issueID, taskID string) (domain.Task, bool, error) {
	var row taskRow
	err := tasks.locking(tx).Where("id = ?", taskID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.Task{}, false, nil
	}
	if err != nil {
		return domain.Task{}, false, err
	}
	if row.ID != taskID || row.IssueID != issueID {
		return domain.Task{}, false, apperr.New(apperr.NotFound, "需求下不存在此派发预约")
	}
	var task domain.Task
	if err := jsonUnmarshal(row.Payload, &task); err != nil {
		return domain.Task{}, false, err
	}
	if task.ID != row.ID || task.IssueID != row.IssueID || task.RunID != row.RunID || task.Status != row.Status || task.WorkflowID == "" {
		return domain.Task{}, false, apperr.New(apperr.Conflict, "派发预约记录不一致")
	}
	return task, true, nil
}

func (c *sqlIssueDispatchReservationRecovery) originalRunIDs(tx *gorm.DB, taskID string) ([]string, error) {
	runTask := c.runs.sqlExecutionContextJSONText("taskId")
	parent := c.runs.sqlExecutionContextJSONText("parentRunId")
	// JSON correlation is not indexed on all supported SQL backends. Keep
	// this scan unlocked and only lock exact Run IDs if needed.
	var candidates []string
	err := tx.Model(&runRow{}).Where(runTask+" = ?", taskID).
		Where("COALESCE(quota_parent_run_id, '') = '' AND COALESCE("+parent+", '') = ''").Limit(2).Pluck("id", &candidates).Error
	return candidates, err
}

func (c *sqlIssueDispatchReservationRecovery) lockRunForLink(tx *gorm.DB, id string) (runRow, error) {
	var run runRow
	err := c.runs.locking(tx).Select("id", "kind", "workflow_id", "status", "execution_context", "quota_parent_run_id", "repository").
		Where("id = ?", id).Take(&run).Error
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && run.ID != id) {
		return runRow{}, apperr.New(apperr.Conflict, "派发的运行已不存在")
	}
	return run, err
}

func (c *sqlIssueDispatchReservationRecovery) bindTask(tx *gorm.DB, task domain.Task, run runRow, projectID string) (domain.Task, error) {
	var ec domain.TelemetryContext
	if err := jsonUnmarshal(run.ExecutionContext, &ec); err != nil {
		return domain.Task{}, err
	}
	status := issuestore.TaskStatusFromRun(run.Status)
	if run.ID == "" || run.Kind == domain.RunKindWorkspace || run.WorkflowID == domain.FreeCollaborationWorkflowID || ec.ParentRunID != "" ||
		(run.QuotaParentRunID != nil && *run.QuotaParentRunID != "") || ec.Purpose != "" ||
		ec.TaskID != task.ID || ec.IssueID != task.IssueID || run.WorkflowID != task.WorkflowID ||
		(ec.WorkflowID != "" && ec.WorkflowID != run.WorkflowID) || (ec.RunID != "" && ec.RunID != run.ID) ||
		(ec.ProjectID != "" && ec.ProjectID != projectID) ||
		(task.RunID != "" && task.RunID != run.ID) || status == "" {
		return domain.Task{}, apperr.New(apperr.Conflict, "派发预约与已提交的原始运行不匹配")
	}
	if task.RunID == run.ID {
		return task, nil
	}
	if task.DispatchGeneration != 0 {
		// Managed generations publish the Run and Task link in one commit.
		// An unbound managed Task cannot be repaired outside that ledger.
		return domain.Task{}, dispatchAttemptConflict()
	}
	var repository domain.RepositoryContext
	if len(run.Repository) != 0 {
		if err := jsonUnmarshal(run.Repository, &repository); err != nil {
			return domain.Task{}, err
		}
	}
	previous := task.Status
	task.RunID, task.Status, task.Repository, task.UpdatedAt = run.ID, status, repository, time.Now().UTC()
	write := tx.Model(&taskRow{}).Where("id = ? AND issue_id = ? AND status = ? AND COALESCE(run_id, '') = ''", task.ID, task.IssueID, previous).
		Updates(map[string]any{"run_id": task.RunID, "status": task.Status, "payload": mustJSON(task), "updated_at": timePtr(task.UpdatedAt)})
	if write.Error != nil {
		return domain.Task{}, write.Error
	}
	if write.RowsAffected != 1 {
		return domain.Task{}, apperr.New(apperr.Conflict, "需求的派发预约已变化")
	}
	return task, nil
}
