// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

var _ issuestore.DispatchTaskReader = (*IssueDispatches)(nil)

func (r *IssueDispatches) IssueDispatchTask(ctx context.Context, taskID string) (issuestore.ScopedTask, bool, error) {
	var zero issuestore.ScopedTask
	if !validProjectID(taskID) {
		return zero, false, nil
	}
	tasks, err := r.readIssueDispatchTasks(ctx, taskID)
	if err != nil || len(tasks) == 0 {
		return zero, false, err
	}
	if len(tasks) != 1 {
		return zero, false, errIssueContentInvalid
	}
	return tasks[0], true, nil
}

func (r *IssueDispatches) IssueDispatchTasks(ctx context.Context) ([]issuestore.ScopedTask, error) {
	return r.readIssueDispatchTasks(ctx, "")
}

func (r *IssueDispatches) readIssueDispatchTasks(ctx context.Context, taskID string) ([]issuestore.ScopedTask, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	issues, err := r.issues.ListIssuesForProjects(ctx, nil)
	if err != nil {
		return nil, err
	}
	tasks := make([]issuestore.ScopedTask, 0)
	group, read := errgroup.WithContext(ctx)
	group.SetLimit(runReadParallelism)
	var guard sync.Mutex
	for _, issue := range issues {
		group.Go(func() error {
			entries, err := r.tasksForIssue(read, issue, taskID)
			if err != nil {
				return err
			}
			guard.Lock()
			tasks = append(tasks, entries...)
			guard.Unlock()
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	slices.SortFunc(tasks, func(a, b issuestore.ScopedTask) int {
		if order := b.Task.CreatedAt.Compare(a.Task.CreatedAt); order != 0 {
			return order
		}
		return cmp.Compare(b.Task.ID, a.Task.ID)
	})
	return tasks, nil
}

func (r *IssueDispatches) tasksForIssue(ctx context.Context, issue domain.Issue, wanted string) ([]issuestore.ScopedTask, error) {
	if issue.ProjectID == "" {
		return nil, nil
	}
	imports, err := r.issues.readImportedIssueHistory(ctx, issue.ID, issue.ProjectID)
	if err != nil {
		return nil, err
	}
	observed := make(map[string]domain.Task, len(imports.tasks))
	for id, item := range imports.tasks {
		if wanted == "" || wanted == id {
			observed[id] = item.task
		}
	}
	query := "SELECT entry_id,payload,operation_id FROM " + r.issues.authority + " WHERE issue_id=? AND kind=?"
	rows := r.issues.query(ctx, query, issue.ID, issueDispatchReceiptKind).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
	var key string
	var raw []byte
	var operation gocql.UUID
	for rows.Scan(&key, &raw, &operation) {
		receipt, err := decodeScyllaIssueDispatchReceipt(issue.ID, key, raw, operation)
		if err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		if receipt.Intent.ProjectID != issue.ProjectID || receipt.State != issueDispatchPublished || wanted != "" && receipt.Task.ID != wanted {
			continue
		}
		if err := imports.verifyReceipt(receipt); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		task, err := r.observeIssueDispatchTask(ctx, receipt)
		if err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		if previous, found := observed[task.ID]; found &&
			(receipt.ImportedGeneration == nil || previous.DispatchGeneration != *receipt.ImportedGeneration || !issuestore.IsAbandonedDispatch(previous)) {
			return nil, errors.Join(errIssueContentInvalid, rows.Close())
		}
		observed[task.ID] = task
	}
	if err := rows.Close(); err != nil || len(observed) == 0 {
		return nil, err
	}
	current, found, err := r.issues.issueRecord(ctx, issue.ID, 0)
	if err != nil || !found || current.project != issue.ProjectID || current.deletionState != "" {
		return nil, err
	}
	result := make([]issuestore.ScopedTask, 0, len(observed))
	for _, task := range observed {
		result = append(result, issuestore.ScopedTask{Task: task, ProjectID: issue.ProjectID})
	}
	return result, nil
}

func (r *IssueDispatches) observeIssueDispatchTask(ctx context.Context, receipt scyllaIssueDispatchReceipt) (domain.Task, error) {
	var zero domain.Task
	address, err := commandAddress(receipt.Task.RunID)
	if err != nil {
		return zero, err
	}
	runs := r.admission.runs
	command, err := runs.readCommandHeader(ctx, address)
	if err != nil {
		return zero, err
	}
	if (command.state != commandActive && command.state != commandDeleted) || issueExecutionLinkFor(command) != receipt.link() ||
		!receipt.matchesRun(command.run) {
		return zero, errIssueContentInvalid
	}
	task := receipt.Task
	status := issuestore.TaskStatusFromRun(command.run.Status)
	if status == "" {
		return zero, errIssueContentInvalid
	}
	if domain.TerminalRunStatus(command.run.Status) {
		link, pending, err := r.issues.readIssueExecutionLink(ctx, task.IssueID, issueExecutionPendingKind, task.RunID)
		if err != nil {
			return zero, err
		}
		if pending {
			if link != receipt.link() {
				return zero, errIssueContentInvalid
			}
			settled, err := runs.verifyIssueExecutionSettled(ctx, r.tasks, link)
			if err != nil {
				return zero, err
			}
			if !settled {
				status = "running"
			}
		}
	}
	if task.Status != status {
		task.Status, task.UpdatedAt = status, command.run.UpdatedAt
	}
	return task, nil
}
