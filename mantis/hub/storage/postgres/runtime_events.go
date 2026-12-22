// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) SnapshotRuntimeProject(ctx context.Context, key storage.ProjectKey, token string) (storage.RuntimeProjectSnapshot, error) {
	var out storage.RuntimeProjectSnapshot
	err := retryTaskTransaction(ctx, func() error {
		var authority pgx.Batch
		authority.BeginTx(pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
		var includeHierarchy bool
		authority.Queue(projectSnapshotAuthorizationSQL, key.Tenant, credentialDigest(token)).QueryRow(func(row pgx.Row) error {
			actor, _, err := scanProjectSnapshotActor(ctx, key, row)
			includeHierarchy = err == nil && actor.CredentialPolicy == ""
			return err
		})

		var err error
		out, err = withTaskBatchStart(ctx, s.pool, &authority, func(tx pgx.Tx) (storage.RuntimeProjectSnapshot, error) {
			// The cursor, tasks and dependencies share the authorized MVCC snapshot.
			var board storage.RuntimeProjectSnapshot
			var batch pgx.Batch
			batch.Queue(projectSnapshotCursorSQL, key.Tenant, key.Project).QueryRow(func(row pgx.Row) error {
				var err error
				board.Cursor, err = scanProjectSnapshotCursor(row)
				return err
			})
			batch.Queue(listRuntimeTasksSQL, key.Tenant, key.Project, "").Query(func(rows pgx.Rows) error {
				var err error
				board.Tasks, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.RuntimeTask, error) {
					return scanRuntimeTask(row)
				})
				return err
			})
			batch.Queue(projectDependencyRowsSQL+` ORDER BY d.task_id,t.position,t.id`, key.Tenant, key.Project).
				Query(func(rows pgx.Rows) error {
					return attachRuntimeProjectDependencies(rows, board.Tasks)
				})
			if includeHierarchy {
				batch.Queue(runtimeTaskHierarchyRowsSQL, key.Tenant, key.Project, "").Query(func(rows pgx.Rows) error {
					return attachRuntimeTaskHierarchy(rows, board.Tasks)
				})
			}
			// This batch only reads. If decoding fails, draining COMMIT cannot
			// persist a partial mutation and the caller receives no snapshot.
			batch.Queue("commit").Exec(func(tag pgconn.CommandTag) error {
				if tag.String() != "COMMIT" {
					return pgx.ErrTxCommitRollback
				}
				return nil
			})
			if err := tx.SendBatch(ctx, &batch).Close(); err != nil {
				return storage.RuntimeProjectSnapshot{}, taskStatementError(err)
			}
			return board, nil
		})
		return err
	})
	return out, err
}

const projectSnapshotCursorSQL = `SELECT event_cursor FROM mantis.projects WHERE tenant_id=$1 AND id=$2`

func readProjectSnapshotCursor(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token string) (int64, error) {
	if err := authorizeProjectSnapshot(ctx, tx, key, token); err != nil {
		return 0, err
	}
	return scanProjectSnapshotCursor(tx.QueryRow(ctx, projectSnapshotCursorSQL, key.Tenant, key.Project))
}

func scanProjectSnapshotCursor(row pgx.Row) (int64, error) {
	var cursor int64
	err := row.Scan(&cursor)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, claimFault("NOT_FOUND", "Project not found.")
	}
	return cursor, err
}

const projectDependencyRowsSQL = `SELECT d.task_id,` + runtimeDependencyFields + runtimeDependencySource

func loadRuntimeProjectDependencies(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, tasks []storage.RuntimeTask) error {
	if len(tasks) == 0 {
		return nil
	}
	ids := make([]string, 0, len(tasks))
	for i := range tasks {
		ids = append(ids, tasks[i].ID)
	}
	rows, err := tx.Query(ctx, projectDependencyRowsSQL+` AND d.task_id=ANY($3::text[])
		ORDER BY d.task_id,t.position,t.id`, key.Tenant, key.Project, ids)
	if err != nil {
		return err
	}
	defer rows.Close()
	return attachRuntimeProjectDependencies(rows, tasks)
}

func attachRuntimeProjectDependencies(rows pgx.Rows, tasks []storage.RuntimeTask) error {
	byID := make(map[string]*storage.RuntimeTask, len(tasks))
	for i := range tasks {
		byID[tasks[i].ID] = &tasks[i]
	}
	for rows.Next() {
		var taskID string
		var dep storage.RuntimeDependency
		if err := rows.Scan(&taskID, &dep.ID, &dep.Change, &dep.Key, &dep.Title, &dep.Status, &dep.Satisfied); err != nil {
			return err
		}
		task := byID[taskID]
		if task == nil {
			return errors.New("project dependency refers to an unlisted task")
		}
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
