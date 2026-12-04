// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

func PutRunnerBinding(ctx context.Context, tx *sql.Tx, id string, in storage.DispatchBinding) (storage.DispatchBinding, error) {
	err := tx.QueryRowContext(ctx, `INSERT INTO dispatch_bindings
		(id,project,base_url,platform_project,workflow_id,runner_id,enabled,version)
		VALUES(?,?,?,?,?,?,?,1)
		ON CONFLICT(project,base_url,platform_project,workflow_id) DO UPDATE SET
			runner_id=excluded.runner_id,enabled=excluded.enabled,
			version=dispatch_bindings.version + (dispatch_bindings.runner_id != excluded.runner_id OR dispatch_bindings.enabled != excluded.enabled)
		RETURNING id,version`, id, in.Project, in.BaseURL, in.PlatformProject, in.WorkflowID, in.RunnerID, in.Enabled).
		Scan(&in.ID, &in.Version)
	return in, err
}

func ReadEnabledRunnerBinding(ctx context.Context, tx *sql.Tx, binding storage.DispatchBinding) (*storage.DispatchBinding, error) {
	binding.Enabled = true
	err := tx.QueryRowContext(ctx, `SELECT id,runner_id,version FROM dispatch_bindings
		WHERE project=? AND base_url=? AND platform_project=? AND workflow_id=? AND enabled=1`,
		binding.Project, binding.BaseURL, binding.PlatformProject, binding.WorkflowID).
		Scan(&binding.ID, &binding.RunnerID, &binding.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &binding, err
}

func ListEnabledRunnerBindings(ctx context.Context, tx *sql.Tx, project string) ([]storage.DispatchBinding, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,base_url,platform_project,workflow_id,runner_id,version FROM dispatch_bindings
		WHERE project=? AND enabled=1 ORDER BY workflow_id,runner_id,id`, project)
	if err != nil {
		return nil, err
	}
	targets := []storage.DispatchBinding{}
	for rows.Next() {
		b := storage.DispatchBinding{Project: project, Enabled: true}
		if err := rows.Scan(&b.ID, &b.BaseURL, &b.PlatformProject, &b.WorkflowID, &b.RunnerID, &b.Version); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		targets = append(targets, b)
	}
	return targets, rows.Err()
}
