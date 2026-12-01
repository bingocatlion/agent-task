package hub

import (
	"context"
	"database/sql"
	"errors"
	"strings"
)

// DispatchBinding is the project Owner's authorized execution target.
type DispatchBinding struct {
	ID              string `json:"id,omitempty"`
	Project         string `json:"project"`
	BaseURL         string `json:"base_url"`
	PlatformProject string `json:"platform_project"`
	WorkflowID      string `json:"workflow_id"`
	RunnerID        string `json:"runner_id"`
	Enabled         bool   `json:"enabled"`
	Version         int    `json:"version,omitempty"`
}

// PutDispatchBinding grants or disables dispatch to an exact platform target.
func (s *Store) PutDispatchBinding(ctx context.Context, actor Actor, in DispatchBinding) (DispatchBinding, error) {
	if err := ownerOnly(actor); err != nil {
		return DispatchBinding{}, err
	}
	in.BaseURL = strings.TrimRight(in.BaseURL, "/")
	if in.ID != "" || in.Version != 0 || !validID(in.Project) || !dispatchEndpoint(in.BaseURL) ||
		!validID(in.PlatformProject) || !validID(in.WorkflowID) || !validID(in.RunnerID) {
		return DispatchBinding{}, fault("VALIDATION", "Use valid project, platform URL, workflow and Runner identifiers.")
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (DispatchBinding, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return DispatchBinding{}, err
		}
		err := tx.QueryRowContext(ctx, `INSERT INTO dispatch_bindings
			(id,project,base_url,platform_project,workflow_id,runner_id,enabled,version)
			VALUES(?,?,?,?,?,?,?,1)
			ON CONFLICT(project,base_url,platform_project,workflow_id) DO UPDATE SET
				runner_id=excluded.runner_id,enabled=excluded.enabled,
				version=dispatch_bindings.version + (dispatch_bindings.runner_id != excluded.runner_id OR dispatch_bindings.enabled != excluded.enabled)
			RETURNING id,version`,
			randomID("b_"), in.Project, in.BaseURL, in.PlatformProject, in.WorkflowID, in.RunnerID, in.Enabled).
			Scan(&in.ID, &in.Version)
		if err != nil {
			return DispatchBinding{}, err
		}
		err = event(ctx, tx, in.Project, "", actor.ID, "dispatch_binding_updated", "", s.now().UnixMilli())
		return in, err
	})
}

// findDispatchBinding resolves the enabled binding under the reservation transaction.
func findDispatchBinding(ctx context.Context, tx *sql.Tx, in DispatchInput) (*DispatchBinding, error) {
	binding := DispatchBinding{Project: in.Project, BaseURL: strings.TrimRight(in.BaseURL, "/"),
		PlatformProject: in.PlatformProject, WorkflowID: in.WorkflowID, Enabled: true}
	err := tx.QueryRowContext(ctx, `SELECT id,runner_id,version FROM dispatch_bindings
		WHERE project=? AND base_url=? AND platform_project=? AND workflow_id=? AND enabled=1`,
		binding.Project, binding.BaseURL, binding.PlatformProject, binding.WorkflowID).
		Scan(&binding.ID, &binding.RunnerID, &binding.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &binding, err
}
