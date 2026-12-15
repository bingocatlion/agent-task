// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"net/url"

	"mantis.local/mantis/hub/storage/sqlite"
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

// DispatchLink is the project-scoped reference to a specific dispatch attempt.
type DispatchLink struct {
	DispatchView
	TaskID string `json:"task_id"`
}

func (s *Store) dispatchLink(ctx context.Context, actor Actor, project, request string) (DispatchLink, error) {
	if err := projectAccess(actor, project); err != nil {
		return DispatchLink{}, err
	}
	if !validID(request) {
		return DispatchLink{}, fault("VALIDATION", "A request ID is required.")
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (DispatchLink, error) {
		d, err := getDispatch(ctx, tx, project, request)
		if errors.Is(err, sql.ErrNoRows) {
			return DispatchLink{}, fault("NOT_FOUND", "Dispatch not found.")
		}
		if err != nil {
			return DispatchLink{}, err
		}
		return DispatchLink{DispatchView: runtimeDispatchView(request, d.Dispatch), TaskID: d.TaskID}, nil
	})
}

// ExecutionProject identifies the workbench project behind an enabled dispatch binding.
type ExecutionProject struct {
	BaseURL         string `json:"base_url"`
	PlatformProject string `json:"platform_project"`
}

func workbenchProjects(targets []DispatchBinding) []ExecutionProject {
	projects := make([]ExecutionProject, 0, len(targets))
	seen := make(map[ExecutionProject]struct{}, len(targets))
	for _, target := range targets {
		project := ExecutionProject{BaseURL: target.BaseURL, PlatformProject: target.PlatformProject}
		if _, exists := seen[project]; !exists {
			projects = append(projects, project)
			seen[project] = struct{}{}
		}
	}
	return projects
}

func (s *Store) executionProjects(ctx context.Context, actor Actor, project string) ([]ExecutionProject, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) ([]ExecutionProject, error) {
		targets, err := sqlite.ListEnabledRunnerBindings(ctx, tx, project)
		return workbenchProjects(targets), err
	})
}

// ProjectDispatches lists the latest execution for each task in the project.
// The full execution history remains available through the platform itself.
func (s *Store) ProjectDispatches(ctx context.Context, actor Actor, project string) ([]ProjectDispatchView, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) ([]ProjectDispatchView, error) {
		rows, err := sqlite.ListProjectRunnerDispatches(ctx, tx, project)
		if err != nil {
			return nil, err
		}
		out := make([]ProjectDispatchView, 0, len(rows))
		for _, row := range rows {
			item := ProjectDispatchView{TaskID: row.TaskID, Title: row.Title, SpecKey: row.SpecKey, DispatchView: DispatchView{
				RequestID: row.RequestID, Attempt: row.Attempt, Status: row.Status, RunID: row.RunID,
				CancelRequested: row.CancelRequested, ReleasePending: row.ReleasePending, Automatic: row.Automatic,
			}}
			item.DispatchView.setTarget(row.Target)
			out = append(out, item)
		}
		return out, nil
	})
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
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (TaskDispatchView, error) {
		out := TaskDispatchView{Targets: []DispatchBinding{}}
		err := sqlite.CheckRunnerTask(ctx, tx, project, taskID)
		if errors.Is(err, sql.ErrNoRows) {
			return out, fault("NOT_FOUND", "Task not found.")
		}
		if err != nil {
			return out, err
		}
		if workerAccess(actor, project) == nil {
			out.Targets, err = sqlite.ListEnabledRunnerBindings(ctx, tx, project)
			if err != nil {
				return out, err
			}
		}
		request, err := sqlite.ReadLatestRunnerRequest(ctx, tx, project, taskID)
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
			v.Evidence, err = sqlite.ReadLatestRunnerEvidence(ctx, tx, taskID)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return out, err
			}
		}
		v.CanResume = d.KeyedCreation() && !d.Automatic && !d.CancelRequested && !d.Terminal() && d.AgentID == actor.ID &&
			workerAccess(actor, project) == nil && requireDispatchLease(ctx, tx, d, s.now().UnixMilli()) == nil
		out.Dispatch = &v
		return out, nil
	})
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
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (Dispatch, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return Dispatch{}, err
		}
		d, err := getDispatch(ctx, tx, project, request)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && (d.AgentID != actor.ID || !d.acceptsCredential(actor) || d.Automatic || !d.KeyedCreation())) {
			return Dispatch{}, fault("NOT_FOUND", "Manual dispatch not found for this Agent.")
		}
		if err != nil || d.Terminal() || d.CancelRequested {
			return d.Dispatch, err
		}
		return d.Dispatch, requireDispatchLease(ctx, tx, d, now)
	})
}
