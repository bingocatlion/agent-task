// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"
)

type runIssueReader interface {
	Issue(string) (domain.Issue, bool)
}

type relationalRunIssueOwner interface {
	IssueRecords() *repo.IssuesRepo
}

func (e *Engine) runIssueStore() runIssueReader {
	if issues := e.executionConfiguration.Issues; issues != nil {
		return issues
	}
	if runs, ok := e.runLifecycle.(relationalRunIssueOwner); ok {
		if issues := runs.IssueRecords(); issues != nil {
			return issues
		}
	}
	return nil
}

// Native dispatch adapters project their task receipt from Run state. Only the
// relational adapter paired with the selected issues updates legacy Task rows.
func (e *Engine) runTaskRecords() *repo.TasksRepo {
	runs, ok := e.runLifecycle.(relationalRunIssueOwner)
	issues, selected := e.runIssueStore().(*repo.IssuesRepo)
	if !ok || !selected || runs.IssueRecords() != issues {
		return nil
	}
	return issues.TaskRecords()
}

func (e *Engine) checkGongfengIssue(run domain.Run) error {
	id := strings.TrimSpace(run.ExecutionContext.IssueID)
	if id == "" {
		return nil
	}
	issues := e.runIssueStore()
	if issues == nil {
		if e.fixedRunnerRuntime {
			return fmt.Errorf("%w: issue-linked execution requires an issue reader", ErrFixedRunnerFeatureUnavailable)
		}
		return nil
	}
	issue, found := issues.Issue(id)
	project := run.ExecutionContext.ProjectID
	if !found {
		if e.fixedRunnerRuntime {
			return apperr.New(apperr.NotFound, "当前项目需求不存在")
		}
		return nil
	}
	if issue.ID != id || (project != "" || e.fixedRunnerRuntime) && issue.ProjectID != project {
		return apperr.New(apperr.NotFound, "当前项目需求不存在")
	}
	if issue.GongfengClosed() {
		return errGongfengIssueClosed
	}
	return nil
}

var errRunIssueAlreadySettled = errors.New("run issue does not need reactivation")

func (e *Engine) markRunRelationsRunning(run domain.Run) {
	issueID := strings.TrimSpace(run.ExecutionContext.IssueID)
	projectID := run.ExecutionContext.ProjectID
	if issues, ok := e.runIssueStore().(interface {
		PatchIssue(string, func(*domain.Issue) error) (domain.Issue, error)
	}); ok && issueID != "" {
		_, err := issues.PatchIssue(issueID, func(issue *domain.Issue) error {
			if issue.ID != issueID || projectID != "" && issue.ProjectID != projectID {
				return issuestore.ErrIssueScopeChanged
			}
			if issue.GongfengClosed() {
				return errGongfengIssueClosed
			}
			switch issue.Status {
			case "done", "closed", "in_progress":
				return errRunIssueAlreadySettled
			}
			issue.Status = "in_progress"
			return nil
		})
		if err != nil && !errors.Is(err, errRunIssueAlreadySettled) {
			log.Printf("reactivate issue for run %s: %v", run.ID, err)
			return
		}
	}
	records := e.runTaskRecords()
	if records == nil || strings.TrimSpace(run.ExecutionContext.TaskID) == "" {
		return
	}
	task, found := records.Task(run.ExecutionContext.TaskID)
	if found && task.ID == run.ExecutionContext.TaskID && task.Status != "running" && taskBelongsToRun(run, task) {
		if err := records.UpdateTaskStatusFromRun(task, run, "running"); err != nil {
			log.Printf("reactivate task for run %s: %v", run.ID, err)
		}
	}
}

func taskBelongsToRun(run domain.Run, task domain.Task) bool {
	if issue := run.ExecutionContext.IssueID; issue != "" && task.IssueID != issue {
		return false
	}
	if task.RunID != "" {
		return task.RunID == run.ID
	}
	// Old task rows could reference an execution only from the Run context.
	return task.ID == run.ExecutionContext.TaskID && task.DispatchGeneration == 0
}

func (e *Engine) deliverRunIssue(run domain.Run, at time.Time) {
	runs, ok := e.runLifecycle.(interface {
		relationalRunIssueOwner
		DeliveryRecords() *repo.DeliveryRepo
	})
	issues, selected := e.runIssueStore().(*repo.IssuesRepo)
	if !ok || !selected || runs.IssueRecords() != issues {
		return
	}
	id := run.ExecutionContext.IssueID
	issue, found := issues.Issue(id)
	if !found || issue.ID != id || run.ExecutionContext.ProjectID != "" && run.ExecutionContext.ProjectID != issue.ProjectID {
		return
	}
	mrs := e.deliveryMRsFromRun(run)
	if err := runs.DeliveryRecords().MarkIssueDeliveredFromSOPInProject(id, issue.ProjectID, mrs, at); err != nil &&
		!errors.Is(err, issuestore.ErrIssueScopeChanged) && !errors.Is(err, issuestore.ErrIssueNotFound) {
		log.Printf("record issue delivery for run %s: %v", run.ID, err)
	}
}
