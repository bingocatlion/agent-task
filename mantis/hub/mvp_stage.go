package hub

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

type MVPStage = storage.MVPStage
type StageAssignment struct {
	Inherit bool     `json:"inherit,omitempty"`
	Project string   `json:"project"`
	Change  string   `json:"change,omitempty"`
	Task    string   `json:"task_id,omitempty"`
	Stage   MVPStage `json:"stage"`
}

func assignStage(ctx context.Context, tx *sql.Tx, project, change, task string, stage MVPStage, onImport bool) error {
	if !validID(stage.ID) || strings.TrimSpace(stage.Name) == "" || stage.Name != strings.TrimSpace(stage.Name) || utf8.RuneCountInString(stage.Name) > 100 {
		return fault("VALIDATION", "Provide a stage ID and display name.")
	}
	if (change == "") == (task == "") {
		return fault("VALIDATION", "Select one change or task.")
	}
	var exists bool
	query := "SELECT EXISTS(SELECT 1 FROM plans WHERE project=? AND change_key=?)"
	key := change
	if task != "" {
		query = "SELECT EXISTS(SELECT 1 FROM tasks WHERE project=? AND id=?)"
		key = task
	}
	if err := tx.QueryRowContext(ctx, query, project, key).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return fault("NOT_FOUND", "Stage assignment target not found.")
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO mvp_stages(project,id,name) VALUES(?,?,?) ON CONFLICT DO NOTHING", project, stage.ID, stage.Name); err != nil {
		return err
	}
	var name string
	if err := tx.QueryRowContext(ctx, "SELECT name FROM mvp_stages WHERE project=? AND id=?", project, stage.ID).Scan(&name); err != nil {
		return err
	}
	if name != stage.Name {
		return fault("CONFLICT", "Stage ID already has a different name.")
	}
	if task != "" {
		_, err := tx.ExecContext(ctx, "INSERT INTO task_mvp_stages(project,task_id,stage_id) VALUES(?,?,?) ON CONFLICT(task_id) DO UPDATE SET stage_id=excluded.stage_id", project, task, stage.ID)
		return err
	}
	if onImport {
		var previous string
		err := tx.QueryRowContext(ctx, "SELECT stage_id FROM plan_mvp_stages WHERE project=? AND change_key=?", project, change).Scan(&previous)
		if err == nil && previous != stage.ID {
			return fault("CONFLICT", "Existing plan stage differs. Reassign explicitly.")
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, "INSERT INTO plan_mvp_stages(project,change_key,stage_id) VALUES(?,?,?) ON CONFLICT(project,change_key) DO UPDATE SET stage_id=excluded.stage_id", project, change, stage.ID)
	return err
}
func (s *Store) SetMVPStage(ctx context.Context, a Actor, in StageAssignment) (StageAssignment, error) {
	if err := ownerOnly(a); err != nil {
		return StageAssignment{}, err
	}
	if err := projectAccess(a, in.Project); err != nil {
		return StageAssignment{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (StageAssignment, error) {
		if in.Inherit {
			if in.Task == "" || in.Change != "" || in.Stage.ID != "" || in.Stage.Name != "" {
				return StageAssignment{}, fault("VALIDATION", "Select a task to restore plan inheritance.")
			}
			if _, err := readSQLiteTask(ctx, tx, in.Project, in.Task); err != nil {
				return StageAssignment{}, err
			}
			result, err := tx.ExecContext(ctx, "DELETE FROM task_mvp_stages WHERE project=? AND task_id=?", in.Project, in.Task)
			if err != nil {
				return StageAssignment{}, err
			}
			n, err := result.RowsAffected()
			if err != nil || n == 0 {
				return in, err
			}
		} else if err := assignStage(ctx, tx, in.Project, in.Change, in.Task, in.Stage, false); err != nil {
			return StageAssignment{}, err
		}
		return in, event(ctx, tx, in.Project, in.Task, a.ID, "mvp_stage_assigned", in.Stage.ID, s.now().UnixMilli())
	})
}

type StageProgress struct {
	Stage    *MVPStage `json:"stage"`
	Total    int       `json:"total"`
	Reviewed int       `json:"reviewed"`
	Doing    int       `json:"doing"`
	Review   int       `json:"review"`
	Blocked  int       `json:"blocked"`
	Synced   int       `json:"synced"`
}

func (s *Store) stageProgress(ctx context.Context, a Actor, in projectRef) ([]StageProgress, error) {
	if err := projectAccess(a, in.Project); err != nil {
		return nil, err
	}
	return authorizedRead(ctx, s, a, func(tx *sql.Tx) ([]StageProgress, error) {
		rows, err := tx.QueryContext(ctx, `SELECT COALESCE(m.id,''),COALESCE(m.name,''),COUNT(*),
 SUM(CASE WHEN t.status='done' AND EXISTS(SELECT 1 FROM task_notes n WHERE n.task_id=t.id AND n.kind='review_approve') THEN 1 ELSE 0 END),
 SUM(t.status='doing'),SUM(t.status='review'),SUM(t.status='blocked'),SUM(t.source='openspec' AND t.status='done' AND t.spec_synced AND NOT t.spec_sync_conflict AND EXISTS(SELECT 1 FROM events e WHERE e.project=t.project AND e.task_id=t.id AND e.kind='spec_synced'))
 FROM tasks t LEFT JOIN task_mvp_stage m ON m.task_id=t.id WHERE t.project=? GROUP BY m.id,m.name ORDER BY m.id`, in.Project)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		list := []StageProgress{}
		for rows.Next() {
			var item StageProgress
			var stage MVPStage
			if err := rows.Scan(&stage.ID, &stage.Name, &item.Total, &item.Reviewed, &item.Doing, &item.Review, &item.Blocked, &item.Synced); err != nil {
				return nil, err
			}
			if stage.ID != "" {
				item.Stage = &stage
			}
			list = append(list, item)
		}
		return list, rows.Err()
	})
}
