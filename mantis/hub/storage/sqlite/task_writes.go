// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

func CheckTaskExists(ctx context.Context, tx *sql.Tx, project, id string) error {
	var found int
	return tx.QueryRowContext(ctx, "SELECT 1 FROM tasks WHERE project=? AND id=?", project, id).Scan(&found)
}

func UpdateTaskMetadata(ctx context.Context, tx *sql.Tx, task storage.RuntimeTask) error {
	labels, err := json.Marshal(task.Labels)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE tasks SET title=?,description=?,priority=?,labels=?,human_only=?,
		status=?,version=version+1 WHERE project=? AND id=?`,
		task.Title, task.Description, task.Priority, string(labels), task.HumanOnly, task.Status, task.Project, task.ID)
	return err
}

func LastTaskPosition(ctx context.Context, tx *sql.Tx, project, change string) (int, error) {
	var position int
	err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(position),-1) FROM tasks WHERE project=? AND change_key=?",
		project, change).Scan(&position)
	return position, err
}

func InsertManualTask(ctx context.Context, tx *sql.Tx, task storage.RuntimeTask, position int) error {
	labels, err := json.Marshal(task.Labels)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO tasks
		(id,project,change_key,spec_key,title,fingerprint,position,priority,status,spec_synced,source,description,labels,human_only)
		VALUES(?,?,?,?,?,'',?,?,'todo',1,?,?,?,?)`, task.ID, task.Project, task.Change, task.Key, task.Title, position,
		task.Priority, task.Source, task.Description, string(labels), task.HumanOnly)
	return err
}

func BumpTaskVersion(ctx context.Context, tx *sql.Tx, project, task string) error {
	_, err := tx.ExecContext(ctx, "UPDATE tasks SET version=version+1 WHERE project=? AND id=?", project, task)
	return err
}

// TaskDependencyCycle reports whether adding the edge closes a cycle in the effective project graph.
func TaskDependencyCycle(ctx context.Context, tx *sql.Tx, project, task, prerequisite string) (bool, error) {
	var cycle bool
	err := tx.QueryRowContext(ctx, `WITH RECURSIVE prerequisites(id) AS (
		SELECT ? UNION
		SELECT d.prerequisite FROM task_deps d
		JOIN prerequisites p ON p.id=d.task_id AND d.enabled=1
		JOIN tasks t ON t.id=d.prerequisite AND t.project=?
	) SELECT EXISTS(SELECT 1 FROM prerequisites WHERE id=?)`, prerequisite, project, task).Scan(&cycle)
	return cycle, err
}

// SetManualTaskDependency preserves the OpenSpec source of disabled edges.
func SetManualTaskDependency(ctx context.Context, tx *sql.Tx, task, prerequisite string, enabled bool) (bool, error) {
	var (
		result sql.Result
		err    error
	)
	if enabled {
		result, err = tx.ExecContext(ctx, `INSERT INTO task_deps(task_id,prerequisite,source,enabled)
			VALUES(?,?,'manual',1)
			ON CONFLICT(task_id,prerequisite) DO UPDATE SET enabled=1 WHERE enabled=0`, task, prerequisite)
	} else {
		result, err = tx.ExecContext(ctx, "UPDATE task_deps SET enabled=0 WHERE task_id=? AND prerequisite=? AND enabled=1",
			task, prerequisite)
	}
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count != 0, err
}

func ReadTaskQueueGroup(ctx context.Context, tx *sql.Tx, task storage.RuntimeTask) ([]storage.TaskQueuePosition, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,position FROM tasks
		WHERE project=? AND change_key=? AND status=? AND priority=? AND (attempt>0)=? AND human_only=? ORDER BY position,id`,
		task.Project, task.Change, task.Status, task.Priority, task.Attempt > 0, task.HumanOnly)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var group []storage.TaskQueuePosition
	for rows.Next() {
		var row storage.TaskQueuePosition
		if err := rows.Scan(&row.ID, &row.Position); err != nil {
			return nil, err
		}
		group = append(group, row)
	}
	return group, rows.Err()
}

func SetTaskQueuePositions(ctx context.Context, tx *sql.Tx, project string, changes []storage.TaskQueuePosition) error {
	for _, row := range changes {
		if _, err := tx.ExecContext(ctx, `UPDATE tasks SET position=?,version=version+1 WHERE project=? AND id=?`, row.Position, project, row.ID); err != nil {
			return err
		}
	}
	return nil
}
