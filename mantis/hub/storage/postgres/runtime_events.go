// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) SnapshotRuntimeProject(ctx context.Context, key storage.ProjectKey, token string) (storage.RuntimeProjectSnapshot, error) {
	var out storage.RuntimeProjectSnapshot
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		// The cursor, tasks and dependencies share one committed MVCC snapshot.
		var err error
		out.Cursor, err = readProjectSnapshotCursor(ctx, tx, key, token)
		if err != nil {
			return err
		}
		out.Tasks, err = listRuntimeTasks(ctx, tx, key, "")
		if err != nil {
			return err
		}
		return loadRuntimeProjectDependencies(ctx, tx, key, out.Tasks)
	})
	return out, err
}

func readProjectSnapshotCursor(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token string) (int64, error) {
	if err := authorizeProjectSnapshot(ctx, tx, key, token); err != nil {
		return 0, err
	}
	var cursor int64
	err := tx.QueryRow(ctx, `SELECT event_cursor FROM mantis.projects WHERE tenant_id=$1 AND id=$2`,
		key.Tenant, key.Project).Scan(&cursor)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, claimFault("NOT_FOUND", "Project not found.")
	}
	return cursor, err
}

func loadRuntimeProjectDependencies(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, tasks []storage.RuntimeTask) error {
	if len(tasks) == 0 {
		return nil
	}
	byID := make(map[string]*storage.RuntimeTask, len(tasks))
	ids := make([]string, 0, len(tasks))
	for i := range tasks {
		byID[tasks[i].ID] = &tasks[i]
		ids = append(ids, tasks[i].ID)
	}
	rows, err := tx.Query(ctx, `SELECT d.task_id,`+runtimeDependencyFields+runtimeDependencySource+` AND d.task_id=ANY($3::text[])
		ORDER BY d.task_id,t.position,t.id`, key.Tenant, key.Project, ids)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var taskID string
		var dep storage.RuntimeDependency
		if err := rows.Scan(&taskID, &dep.ID, &dep.Change, &dep.Key, &dep.Title, &dep.Status, &dep.Satisfied); err != nil {
			return err
		}
		task := byID[taskID]
		task.Dependencies = append(task.Dependencies, dep)
	}
	return rows.Err()
}

func (s *Schema) ReadRuntimeProjectEvents(ctx context.Context, key storage.ProjectKey, token string, after int64, checkCursor bool) (storage.RuntimeProjectEventPage, error) {
	if after < 0 {
		return storage.RuntimeProjectEventPage{}, claimFault("VALIDATION", "Invalid event cursor.")
	}
	var page storage.RuntimeProjectEventPage
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		head, err := readProjectSnapshotCursor(ctx, tx, key, token)
		if err != nil {
			return err
		}
		if checkCursor && after > head {
			return claimFault("CURSOR_RESET", "The event cursor is no longer in this project history. Read a fresh snapshot.")
		}
		page, err = readRuntimeProjectEvents(ctx, tx, key, after)
		return err
	})
	return page, err
}

func readRuntimeProjectEvents(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, after int64) (storage.RuntimeProjectEventPage, error) {
	rows, err := tx.Query(ctx, `SELECT cursor,COALESCE(task_id,''),actor,kind,status,created_at FROM mantis.project_events
		WHERE tenant_id=$1 AND project_id=$2 AND cursor>$3 ORDER BY cursor LIMIT $4`, key.Tenant, key.Project, after, storage.ProjectEventPageSize)
	if err != nil {
		return storage.RuntimeProjectEventPage{}, err
	}
	items, err := pgx.CollectRows(rows, pgx.RowToStructByPos[storage.RuntimeProjectEvent])
	if err != nil {
		return storage.RuntimeProjectEventPage{}, err
	}
	page := storage.RuntimeProjectEventPage{Items: items, Next: after}
	if len(items) > 0 {
		page.Next = items[len(items)-1].Cursor
	}
	return page, nil
}
