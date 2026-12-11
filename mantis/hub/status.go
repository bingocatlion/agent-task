package hub

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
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
	MVPStage  *MVPStage `json:"mvp_stage,omitempty"`
	Change    string    `json:"change"`
	Goal      string    `json:"goal"`
	Updated   time.Time `json:"updated_at"`
	TaskCount int       `json:"task_count"`
}

func event(ctx context.Context, tx *sql.Tx, project, task, actor, kind, status string, at int64) error {
	return sqlite.AppendProjectEvent(ctx, tx, project, task, actor, kind, status, at)
}

func (s *Store) Events(ctx context.Context, actor Actor, project string, after int64) (EventPage, error) {
	if err := projectAccess(actor, project); err != nil {
		return EventPage{}, err
	}
	if after < 0 {
		return EventPage{}, fault("VALIDATION", "Invalid event cursor.")
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (EventPage, error) {
		return readProjectEvents(ctx, tx, project, after)
	})
}

const projectEventPageSize = storage.ProjectEventPageSize

func readProjectEvents(ctx context.Context, tx *sql.Tx, project string, after int64) (EventPage, error) {
	page, err := sqlite.ReadProjectEventPage(ctx, tx, project, after)
	if err != nil {
		return EventPage{}, err
	}
	return runtimeEventPage(page), nil
}

func (s *Store) Plans(ctx context.Context, actor Actor, project string) ([]Plan, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) ([]Plan, error) {
		rows, err := sqlite.ListProjectPlans(ctx, tx, project)
		if err != nil {
			return nil, err
		}
		out := make([]Plan, 0, len(rows))
		for _, row := range rows {
			out = append(out, runtimePlan(row))
		}
		return out, nil
	})
}

func runtimePlan(row storage.RuntimePlan) Plan {
	return Plan{MVPStage: row.MVPStage, Change: row.Change, Goal: row.Goal, Updated: row.Updated.UTC(), TaskCount: row.TaskCount}
}

func (s *Store) getChange(ctx context.Context, actor Actor, in changeRef) (Plan, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return Plan{}, err
	}
	if !validID(in.Change) {
		return Plan{}, fault("VALIDATION", "A valid change is required.")
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (Plan, error) {
		result, err := sqlite.ReadPlan(ctx, tx, in.Project, in.Change)
		if errors.Is(err, sql.ErrNoRows) {
			return Plan{}, fault("NOT_FOUND", "Change not found.")
		}
		return runtimePlan(result), err
	})
}

func runtimeEventPage(page storage.RuntimeProjectEventPage) EventPage {
	out := EventPage{Items: make([]Event, 0, len(page.Items)), Next: page.Next}
	for _, item := range page.Items {
		out.Items = append(out.Items, Event{Cursor: item.Cursor, TaskID: item.TaskID, Actor: item.Actor,
			Kind: item.Kind, Status: item.Status, At: item.At.UTC()})
	}
	return out
}
