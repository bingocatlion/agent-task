// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/openspecfile/codec"
)

// AdvancePlan increments the import version and preserves the goal on an empty update.
func AdvancePlan(ctx context.Context, tx *sql.Tx, project, change, goal string, now int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO plans(project,change_key,goal,updated) VALUES(?,?,?,?)
		ON CONFLICT(project,change_key) DO UPDATE SET
		goal=CASE WHEN excluded.goal='' THEN plans.goal ELSE excluded.goal END,updated=excluded.updated,import_version=plans.import_version+1`,
		project, change, goal, now)
	return err
}

func ReadChecklistFingerprint(ctx context.Context, tx *sql.Tx, project, change, key string) (string, error) {
	var fingerprint string
	err := tx.QueryRowContext(ctx, "SELECT fingerprint FROM tasks WHERE project=? AND change_key=? AND spec_key=?",
		project, change, key).Scan(&fingerprint)
	return fingerprint, err
}

func InsertChecklistTask(ctx context.Context, tx *sql.Tx, taskID, project, change, status string, entry codec.Entry, position int) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO tasks(id,project,change_key,spec_key,title,fingerprint,position,priority,status,spec_synced)
		VALUES(?,?,?,?,?,?,?,?,?,?)`, taskID, project, change, entry.Key, entry.Title, entry.Fingerprint, position, entry.Priority, status, entry.Done)
	return err
}

func ReadImportedTaskID(ctx context.Context, tx *sql.Tx, project, change, key string) (string, error) {
	var id string
	err := tx.QueryRowContext(ctx, "SELECT id FROM tasks WHERE project=? AND change_key=? AND spec_key=? AND source='openspec'",
		project, change, key).Scan(&id)
	return id, err
}

func InsertChecklistDependency(ctx context.Context, tx *sql.Tx, task, prerequisite string) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO task_deps(task_id,prerequisite) VALUES(?,?)", task, prerequisite)
	return err
}

func ListChecklistDependencies(ctx context.Context, tx *sql.Tx, task string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, "SELECT prerequisite FROM task_deps WHERE task_id=? AND source='openspec'", task)
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		var prerequisite string
		if err := rows.Scan(&prerequisite); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		out = append(out, prerequisite)
	}
	return out, rows.Err()
}

func UpdatePlanSource(ctx context.Context, tx *sql.Tx, project, change, repository, digest string) (bool, error) {
	result, err := tx.ExecContext(ctx, `UPDATE plans SET repository_id=?,source_sha256=?
		WHERE project=? AND change_key=? AND EXISTS (
			SELECT 1 FROM repository_bindings WHERE id=? AND project=?
		)`, repository, digest, project, change, repository, project)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func CountImportedChecklistTasks(ctx context.Context, tx *sql.Tx, project, change string) (int, error) {
	var count int
	err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM tasks WHERE project=? AND change_key=? AND source='openspec'",
		project, change).Scan(&count)
	return count, err
}
