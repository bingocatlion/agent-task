// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

const taskHierarchySchemaVersion = 65

func TaskHierarchyAvailable(ctx context.Context, db cutoverReader) (bool, error) {
	var version int
	err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version)
	return version >= taskHierarchySchemaVersion, err
}

func requireTaskHierarchyCutoverSupport(ctx context.Context, db cutoverReader, version int) error {
	if version < taskHierarchySchemaVersion {
		return nil
	}
	var present bool
	if err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM task_hierarchy)").Scan(&present); err != nil {
		return err
	}
	if present {
		return errors.New("target does not yet support SQLite task hierarchy")
	}
	return nil
}

// InsertTaskParent reports a missing or out-of-project parent without disclosing it.
func InsertTaskParent(ctx context.Context, tx *sql.Tx, project, child, parent string) (bool, error) {
	result, err := tx.ExecContext(ctx, `INSERT INTO task_hierarchy(project,child_task_id,parent_task_id)
		SELECT project,?,id FROM tasks WHERE project=? AND id=?`, child, project, parent)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

type TaskHierarchy = storage.TaskHierarchy

// ReadTaskHierarchy loads all requested relationships and status counts in
// one project-scoped read. Status comes from the original child task rows.
func ReadTaskHierarchy(ctx context.Context, tx *sql.Tx, project, task, change string) (map[string]TaskHierarchy, error) {
	available, err := TaskHierarchyAvailable(ctx, tx)
	if err != nil || !available {
		return nil, err
	}
	args := []any{sql.Named("project", project)}
	childFilter, parentFilter := "", ""
	switch {
	case task != "":
		childFilter = " AND h.child_task_id=:task"
		parentFilter = " AND h.parent_task_id=:task"
		args = append(args, sql.Named("task", task))
	case change != "":
		childFilter = " AND h.child_task_id IN (SELECT id FROM tasks WHERE project=:project AND change_key=:change)"
		parentFilter = " AND h.parent_task_id IN (SELECT id FROM tasks WHERE project=:project AND change_key=:change)"
		args = append(args, sql.Named("change", change))
	}
	rows, err := tx.QueryContext(ctx, `SELECT h.child_task_id,h.parent_task_id,0,0,0,0,0
		FROM task_hierarchy h WHERE h.project=:project`+childFilter+`
		UNION ALL
		SELECT h.parent_task_id,'',sum(t.status='todo'),sum(t.status='doing'),sum(t.status='review'),
			sum(t.status='done'),sum(t.status='blocked')
		FROM task_hierarchy h JOIN tasks t ON t.id=h.child_task_id AND t.project=h.project
		WHERE h.project=:project`+parentFilter+` GROUP BY h.parent_task_id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[string]TaskHierarchy)
	for rows.Next() {
		var id string
		var entry TaskHierarchy
		if err := rows.Scan(&id, &entry.Parent, &entry.Todo, &entry.Doing, &entry.Review, &entry.Done, &entry.Blocked); err != nil {
			return nil, err
		}
		if entry.Parent != "" {
			prior := result[id]
			prior.Parent = entry.Parent
			result[id] = prior
		} else {
			entry.Parent = result[id].Parent
			result[id] = entry
		}
	}
	return result, rows.Err()
}
