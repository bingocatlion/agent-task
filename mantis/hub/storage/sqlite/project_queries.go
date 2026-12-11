// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

type writeExecutor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

// InsertProject creates a project without replacing an existing policy.
func InsertProject(ctx context.Context, db writeExecutor, project storage.RuntimeProject) (bool, error) {
	result, err := db.ExecContext(ctx, `INSERT INTO projects(id,unblock_on) VALUES(?,?) ON CONFLICT(id) DO NOTHING`,
		project.ID, project.UnblockOn)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count != 0, err
}

// ListProjects returns all projects for the Owner or the exact Agent project.
func ListProjects(ctx context.Context, tx *sql.Tx, owner bool, project string) ([]storage.RuntimeProject, error) {
	rows, err := tx.QueryContext(ctx, "SELECT id,unblock_on FROM projects WHERE ? OR id=? ORDER BY id", owner, project)
	if err != nil {
		return nil, err
	}
	var out []storage.RuntimeProject
	for rows.Next() {
		var item storage.RuntimeProject
		if err := rows.Scan(&item.ID, &item.UnblockOn); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// CheckProjectExists returns sql.ErrNoRows for an unknown project.
func CheckProjectExists(ctx context.Context, tx *sql.Tx, project string) error {
	var exists int
	return tx.QueryRowContext(ctx, "SELECT 1 FROM projects WHERE id=?", project).Scan(&exists)
}

// AppendProjectEvent records an event in the caller's transaction.
func AppendProjectEvent(ctx context.Context, tx *sql.Tx, project, task, actor, kind, status string, at int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO events(project,task_id,actor,kind,status,created) VALUES(?,NULLIF(?,''),?,?,?,?)`,
		project, task, actor, kind, status, at)
	return err
}

func ProjectEventHead(ctx context.Context, tx *sql.Tx, project string) (int64, error) {
	var cursor int64
	err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(cursor),0) FROM events WHERE project=?`, project).Scan(&cursor)
	return cursor, err
}

func ReadProjectEventPage(ctx context.Context, tx *sql.Tx, project string, after int64) (storage.RuntimeProjectEventPage, error) {
	rows, err := tx.QueryContext(ctx, `SELECT cursor,COALESCE(task_id,''),actor,kind,status,created FROM events
		WHERE project=? AND cursor>? ORDER BY cursor LIMIT ?`, project, after, storage.ProjectEventPageSize)
	if err != nil {
		return storage.RuntimeProjectEventPage{}, err
	}
	out := storage.RuntimeProjectEventPage{Items: []storage.RuntimeProjectEvent{}, Next: after}
	for rows.Next() {
		var item storage.RuntimeProjectEvent
		var at int64
		if err := rows.Scan(&item.Cursor, &item.TaskID, &item.Actor, &item.Kind, &item.Status, &at); err != nil {
			return storage.RuntimeProjectEventPage{}, errors.Join(err, rows.Close())
		}
		item.At = time.UnixMilli(at).UTC()
		out.Next = item.Cursor
		out.Items = append(out.Items, item)
	}
	return out, rows.Err()
}

const planCounts = `SELECT p.change_key,p.goal,p.updated,
	(SELECT COUNT(*) FROM tasks t WHERE t.project=p.project AND t.change_key=p.change_key)
	`
const planFields = planCounts + `,s.id,s.name FROM plans p LEFT JOIN plan_mvp_stages x ON x.project=p.project AND x.change_key=p.change_key
    LEFT JOIN mvp_stages s ON s.project=x.project AND s.id=x.stage_id`

func scanPlan(row interface{ Scan(...any) error }) (storage.RuntimePlan, error) {
	var p storage.RuntimePlan
	var at int64
	var id, name sql.NullString
	err := row.Scan(&p.Change, &p.Goal, &at, &p.TaskCount, &id, &name)
	if id.Valid {
		p.MVPStage = &storage.MVPStage{ID: id.String, Name: name.String}
	}
	p.Updated = time.UnixMilli(at).UTC()
	return p, err
}

// ListProjectPlans reads summaries ordered by most recent import.
func ListProjectPlans(ctx context.Context, tx *sql.Tx, project string) ([]storage.RuntimePlan, error) {
	fields, err := versionedStageSQL(ctx, tx, planFields, planCounts+",NULL,NULL FROM plans p")
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, fields+" WHERE p.project=? ORDER BY p.updated DESC,p.change_key", project)
	if err != nil {
		return nil, err
	}
	out := []storage.RuntimePlan{}
	for rows.Next() {
		p, err := scanPlan(rows)
		if err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func ReadPlan(ctx context.Context, tx *sql.Tx, project, change string) (storage.RuntimePlan, error) {
	fields, err := versionedStageSQL(ctx, tx, planFields, planCounts+",NULL,NULL FROM plans p")
	if err != nil {
		return storage.RuntimePlan{}, err
	}
	return scanPlan(tx.QueryRowContext(ctx, fields+" WHERE p.project=? AND p.change_key=?", project, change))
}
