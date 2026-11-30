package hub

import (
	"context"
	"database/sql"
	"time"
)

type Event struct {
	Cursor int64     `json:"cursor"`
	TaskID string    `json:"task_id,omitempty"`
	Actor  string    `json:"actor"`
	Kind   string    `json:"kind"`
	Status string    `json:"status,omitempty"`
	At     time.Time `json:"at"`
}
type EventPage struct {
	Items []Event `json:"items"`
	Next  int64   `json:"next_cursor"`
}
type Plan struct {
	Change    string    `json:"change"`
	Goal      string    `json:"goal"`
	Updated   time.Time `json:"updated_at"`
	TaskCount int       `json:"task_count"`
}

func event(ctx context.Context, tx *sql.Tx, project, task, actor, kind, status string, at int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO events(project,task_id,actor,kind,status,created) VALUES(?,NULLIF(?,''),?,?,?,?)`,
		project, task, actor, kind, status, at)
	return err
}

func (s *Store) Events(ctx context.Context, actor Actor, project string, after int64) (EventPage, error) {
	if err := projectAccess(actor, project); err != nil {
		return EventPage{}, err
	}
	if after < 0 {
		return EventPage{}, fault("VALIDATION", "Invalid event cursor.")
	}
	rows, err := s.db.QueryContext(ctx, `SELECT cursor,COALESCE(task_id,''),actor,kind,status,created FROM events
		WHERE project=? AND cursor>? ORDER BY cursor LIMIT 200`, project, after)
	if err != nil {
		return EventPage{}, err
	}
	defer rows.Close()
	out := EventPage{Items: []Event{}, Next: after}
	for rows.Next() {
		var item Event
		var at int64
		if err := rows.Scan(&item.Cursor, &item.TaskID, &item.Actor, &item.Kind, &item.Status, &at); err != nil {
			return EventPage{}, err
		}
		item.At = time.UnixMilli(at).UTC()
		out.Next = item.Cursor
		out.Items = append(out.Items, item)
	}
	return out, rows.Err()
}

func (s *Store) Plans(ctx context.Context, actor Actor, project string) ([]Plan, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT p.change_key,p.goal,p.updated,
		(SELECT COUNT(*) FROM tasks t WHERE t.project=p.project AND t.change_key=p.change_key)
		FROM plans p WHERE p.project=? ORDER BY p.updated DESC,p.change_key`, project)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Plan{}
	for rows.Next() {
		var p Plan
		var at int64
		if err := rows.Scan(&p.Change, &p.Goal, &at, &p.TaskCount); err != nil {
			return nil, err
		}
		p.Updated = time.UnixMilli(at).UTC()
		out = append(out, p)
	}
	return out, rows.Err()
}
