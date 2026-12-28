// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"

	"agentflow/internal/domain"
)

type taskViewRow struct {
	ID, IssueID, RunID string
	Payload            []byte
	LinkedRunID        string
	IssueProjectID     string
	TaskRunState
}

// TaskViews reads the current Run state alongside the persisted Task rows.
// It is safe to use through an adapter with read-only Task privileges.
func (r *TasksRepo) TaskViews(ctx context.Context) ([]domain.Task, error) {
	return r.readTaskViews(ctx, "")
}

func (r *TasksRepo) TaskView(ctx context.Context, id string) (domain.Task, bool, error) {
	if id == "" {
		return domain.Task{}, false, nil
	}
	tasks, err := r.readTaskViews(ctx, id)
	if err != nil || len(tasks) == 0 {
		return domain.Task{}, false, err
	}
	return tasks[0], true, nil
}

func (r *TasksRepo) readTaskViews(ctx context.Context, taskID string) ([]domain.Task, error) {
	runJoin := "r.id = t.run_id"
	issueJoin := "i.id = t.issue_id"
	if r.isMySQL() {
		runJoin += " AND CAST(r.id AS BINARY) = CAST(t.run_id AS BINARY)"
		issueJoin += " AND CAST(i.id AS BINARY) = CAST(t.issue_id AS BINARY)"
	}
	runIssue := r.sqlColumnJSONText("r.execution_context", "issueId")
	runProject := r.sqlColumnJSONText("r.execution_context", "projectId")
	legacyIssueProject := r.sqlColumnJSONText("i.payload", "projectId")
	query := r.DB.WithContext(ctx).Table("tasks AS t").
		Select(`t.id, COALESCE(t.issue_id, '') AS issue_id, COALESCE(t.run_id, '') AS run_id, t.payload,
			COALESCE(r.id, '') AS linked_run_id, COALESCE(r.kind, '') AS run_kind, COALESCE(r.status, '') AS status,
			COALESCE(NULLIF(`+runIssue+`, 'null'), '') AS run_issue_id,
			COALESCE(NULLIF(`+runProject+`, 'null'), '') AS run_project_id,
			COALESCE(NULLIF(i.project_id, ''), NULLIF(`+legacyIssueProject+`, 'null'), '') AS issue_project_id,
			EXISTS (SELECT 1 FROM run_nodes WHERE run_id = r.id AND status IN ?) AS has_active_nodes`,
			[]string{"running", "pending_input"}).
		Joins("LEFT JOIN runs AS r ON " + runJoin).
		Joins("LEFT JOIN issues AS i ON " + issueJoin).
		Order("t.created_at DESC, t.id DESC")
	if taskID != "" {
		query = query.Where("t.id = ?", taskID).Limit(1)
	}
	var rows []taskViewRow
	if err := query.Scan(&rows).Error; err != nil {
		return nil, err
	}
	tasks := make([]domain.Task, 0, len(rows))
	for _, row := range rows {
		var task domain.Task
		if err := jsonUnmarshal(row.Payload, &task); err != nil {
			continue // Keep the legacy behavior for unreadable payloads.
		}
		if row.belongsToTask(task) {
			if status := row.TaskStatus(); status != "" {
				task.Status = status
			}
		}
		tasks = append(tasks, task)
	}
	return tasks, nil
}

// Unattached and moved tasks keep their stored outcome. Matching a Run ID
// alone must never report the outcome of a Run for another Issue or project.
func (row taskViewRow) belongsToTask(task domain.Task) bool {
	return row.ID == task.ID && row.IssueID == task.IssueID && row.RunID != "" &&
		row.LinkedRunID == row.RunID && row.RunID == task.RunID &&
		row.MatchesIssue(task.IssueID, row.IssueProjectID)
}
