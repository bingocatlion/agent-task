// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"fmt"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"gorm.io/gorm"
)

// CanWriteTaskOutcomes reports whether the verified runtime role owns SQL Task writes.
func (r *RunsRepo) CanWriteTaskOutcomes() bool {
	return r.issues != nil && r.issues.tasks != nil && !r.nativeFamilyWorker && r.nativeFamilyAPI == nil &&
		(r.scyllaMySQLRuntime == nil || r.scyllaMySQLRuntime.api)
}

// persistTerminalTaskStatus runs in the existing Run commit. Dedicated
// execution roles with read-only task tables keep the API-side projection.
func (r *RunsRepo) persistTerminalTaskStatus(tx *gorm.DB, run domain.Run) error {
	if !r.CanWriteTaskOutcomes() || !domain.TerminalRunStatus(run.Status) || run.HasActiveNode() ||
		run.IsWorkspace() || run.ExecutionContext.ParentRunID != "" || run.ExecutionContext.IsEvolutionReplay() {
		return nil
	}
	records := r.issues.tasks
	status := issuestore.TaskStatusFromRun(run.Status)
	taskID := run.ExecutionContext.TaskID
	query := r.locking(tx)
	if taskID == "" {
		query = query.Where("run_id = ?", run.ID)
	} else {
		query = query.Where("(run_id = ? OR (id = ? AND COALESCE(run_id, '') = ''))", run.ID, taskID)
	}
	if issueID := run.ExecutionContext.IssueID; issueID != "" {
		query = query.Where("issue_id = ?", issueID)
	}
	var rows []taskRow
	if err := query.Where("COALESCE(status, '') <> ?", status).Order("id").Find(&rows).Error; err != nil {
		return fmt.Errorf("load tasks for terminal run %s: %w", run.ID, err)
	}
	for _, row := range rows {
		if (row.RunID != run.ID && (row.RunID != "" || row.ID != taskID)) ||
			(run.ExecutionContext.IssueID != "" && row.IssueID != run.ExecutionContext.IssueID) {
			continue
		}
		var task domain.Task
		if err := jsonUnmarshal(row.Payload, &task); err != nil {
			return fmt.Errorf("read task %s for terminal run: %w", row.ID, err)
		}
		if task.ID != row.ID || task.RunID != row.RunID || task.IssueID != row.IssueID ||
			issuestore.IsAbandonedDispatch(task) || (task.RunID == "" && task.DispatchGeneration != 0) {
			continue
		}
		if err := updateTaskStatus(records.taskStatusFromRunQuery(tx, task, run), task, status); err != nil {
			return fmt.Errorf("commit outcome of task %s: %w", task.ID, err)
		}
	}
	return nil
}
