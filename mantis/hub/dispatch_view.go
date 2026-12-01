// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
)

type DispatchView struct {
	RequestID       string `json:"request_id"`
	Attempt         int    `json:"attempt"`
	Status          string `json:"status"`
	WorkflowID      string `json:"workflow_id,omitempty"`
	RunnerID        string `json:"runner_id,omitempty"`
	RunID           string `json:"run_id,omitempty"`
	RunURL          string `json:"run_url,omitempty"`
	PlatformProject string `json:"platform_project,omitempty"`
	CancelRequested bool   `json:"cancel_requested,omitempty"`
	ReleasePending  bool   `json:"release_pending,omitempty"`
	Automatic       bool   `json:"automatic,omitempty"`
	CanResume       bool   `json:"can_resume,omitempty"`
	Evidence        string `json:"evidence,omitempty"`
}

type TaskDispatchView struct {
	Targets  []DispatchBinding `json:"targets"`
	Dispatch *DispatchView     `json:"dispatch,omitempty"`
}

type ProjectDispatchView struct {
	DispatchView
	TaskID  string `json:"task_id"`
	Title   string `json:"title"`
	SpecKey string `json:"spec_key"`
}

// ProjectDispatches lists the latest execution for each task in the project.
// The full execution history remains available through the platform itself.
func (s *Store) ProjectDispatches(ctx context.Context, actor Actor, project string) ([]ProjectDispatchView, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT t.id,t.title,t.spec_key,d.request_id,d.attempt,d.status,d.run_id,
		d.target_snapshot,d.cancel_requested,d.release_pending,d.automatic
		FROM tasks t JOIN dispatches d ON d.task_id=t.id AND d.project=t.project
		WHERE t.project=? AND d.attempt=(SELECT MAX(old.attempt) FROM dispatches old WHERE old.task_id=t.id)
		ORDER BY t.change_key,t.position,t.id`, project)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ProjectDispatchView{}
	for rows.Next() {
		var item ProjectDispatchView
		var snapshot string
		if err := rows.Scan(&item.TaskID, &item.Title, &item.SpecKey, &item.RequestID, &item.Attempt, &item.Status, &item.RunID,
			&snapshot, &item.CancelRequested, &item.ReleasePending, &item.Automatic); err != nil {
			return nil, err
		}
		if snapshot != "" {
			var binding DispatchBinding
			if err := json.Unmarshal([]byte(snapshot), &binding); err != nil {
				return nil, err
			}
			item.DispatchView.setTarget(&binding)
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (v *DispatchView) setTarget(target *DispatchBinding) {
	if target == nil {
		return
	}
	v.WorkflowID, v.RunnerID = target.WorkflowID, target.RunnerID
	v.PlatformProject = target.PlatformProject
	if v.RunID != "" && dispatchEndpoint(target.BaseURL) {
		v.RunURL = target.BaseURL + "/#/runs/" + url.PathEscape(v.RunID)
	}
}

func (s *Store) TaskDispatch(ctx context.Context, actor Actor, project, taskID string) (TaskDispatchView, error) {
	if err := projectAccess(actor, project); err != nil {
		return TaskDispatchView{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (TaskDispatchView, error) {
		out := TaskDispatchView{Targets: []DispatchBinding{}}
		var task string
		err := tx.QueryRowContext(ctx, `SELECT id FROM tasks WHERE project=? AND id=?`, project, taskID).Scan(&task)
		if errors.Is(err, sql.ErrNoRows) {
			return out, fault("NOT_FOUND", "Task not found.")
		}
		if err != nil {
			return out, err
		}
		if workerAccess(actor, project) == nil {
			out.Targets, err = enabledDispatchTargets(ctx, tx, project)
			if err != nil {
				return out, err
			}
		}
		var request string
		err = tx.QueryRowContext(ctx, `SELECT request_id FROM dispatches WHERE project=? AND task_id=? ORDER BY attempt DESC LIMIT 1`, project, task).Scan(&request)
		if errors.Is(err, sql.ErrNoRows) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		d, err := getDispatch(ctx, tx, project, request)
		if err != nil {
			return out, err
		}
		v := DispatchView{RequestID: request, Attempt: d.Attempt, Status: d.Status, RunID: d.RunID,
			CancelRequested: d.CancelRequested, ReleasePending: d.ReleasePending, Automatic: d.Automatic}
		v.setTarget(d.Target)
		if d.Terminal() {
			err = tx.QueryRowContext(ctx, `SELECT body FROM task_notes WHERE task_id=? AND kind IN ('runner_result','runner_result_stale') ORDER BY seq DESC LIMIT 1`, task).Scan(&v.Evidence)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return out, err
			}
		}
		v.CanResume = d.KeyedCreation() && !d.Automatic && !d.CancelRequested && !d.Terminal() && d.agent == actor.ID &&
			workerAccess(actor, project) == nil && requireDispatchLease(ctx, tx, d, s.now().UnixMilli()) == nil
		out.Dispatch = &v
		return out, nil
	})
}

func enabledDispatchTargets(ctx context.Context, tx *sql.Tx, project string) ([]DispatchBinding, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,base_url,platform_project,workflow_id,runner_id,version FROM dispatch_bindings
		WHERE project=? AND enabled=1 ORDER BY workflow_id,runner_id,id`, project)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	targets := []DispatchBinding{}
	for rows.Next() {
		b := DispatchBinding{Project: project, Enabled: true}
		if err := rows.Scan(&b.ID, &b.BaseURL, &b.PlatformProject, &b.WorkflowID, &b.RunnerID, &b.Version); err != nil {
			return nil, err
		}
		targets = append(targets, b)
	}
	return targets, rows.Err()
}

// ResumeManualDispatch resolves an already reserved request using the real
// Agent and snapshot. It cannot claim a task or advance automatic work.
func (s *Store) ResumeManualDispatch(ctx context.Context, actor Actor, project, request string) (Dispatch, error) {
	if err := workerAccess(actor, project); err != nil {
		return Dispatch{}, err
	}
	if !validID(request) {
		return Dispatch{}, fault("VALIDATION", "A request ID is required.")
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (Dispatch, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return Dispatch{}, err
		}
		d, err := getDispatch(ctx, tx, project, request)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && (d.agent != actor.ID || d.Automatic || !d.KeyedCreation())) {
			return Dispatch{}, fault("NOT_FOUND", "Manual dispatch not found for this Agent.")
		}
		if err != nil || d.Terminal() || d.CancelRequested {
			return d.Dispatch, err
		}
		return d.Dispatch, requireDispatchLease(ctx, tx, d, now)
	})
}
