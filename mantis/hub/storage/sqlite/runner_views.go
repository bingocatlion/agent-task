// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
)

// ListProjectRunnerDispatches returns the latest published attempt for each task.
func ListProjectRunnerDispatches(ctx context.Context, tx *sql.Tx, project string) ([]storage.RuntimeProjectDispatch, error) {
	rows, err := tx.QueryContext(ctx, `SELECT t.id,t.title,t.spec_key,d.request_id,d.attempt,d.status,d.run_id,
		d.target_snapshot,d.cancel_requested,d.release_pending,d.automatic
		FROM tasks t JOIN dispatches d ON d.task_id=t.id AND d.project=t.project
		WHERE t.project=? AND d.attempt=(SELECT MAX(old.attempt) FROM dispatches old WHERE old.task_id=t.id)
		ORDER BY t.change_key,t.position,t.id`, project)
	if err != nil {
		return nil, err
	}
	var out []storage.RuntimeProjectDispatch
	for rows.Next() {
		var item storage.RuntimeProjectDispatch
		var snapshot string
		if err := rows.Scan(&item.TaskID, &item.Title, &item.SpecKey, &item.RequestID, &item.Attempt, &item.Status, &item.RunID,
			&snapshot, &item.CancelRequested, &item.ReleasePending, &item.Automatic); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		if snapshot != "" {
			var binding storage.DispatchBinding
			if err := json.Unmarshal([]byte(snapshot), &binding); err != nil {
				return nil, errors.Join(err, rows.Close())
			}
			item.Target = &binding
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func CheckRunnerTask(ctx context.Context, tx *sql.Tx, project, task string) error {
	var out string
	return tx.QueryRowContext(ctx, "SELECT id FROM tasks WHERE project=? AND id=?", project, task).Scan(&out)
}

func ReadLatestRunnerRequest(ctx context.Context, tx *sql.Tx, project, task string) (string, error) {
	var request string
	err := tx.QueryRowContext(ctx, "SELECT request_id FROM dispatches WHERE project=? AND task_id=? ORDER BY attempt DESC LIMIT 1",
		project, task).Scan(&request)
	return request, err
}

func ReadLatestRunnerEvidence(ctx context.Context, tx *sql.Tx, task string) (string, error) {
	var body string
	err := tx.QueryRowContext(ctx, `SELECT body FROM task_notes WHERE task_id=?
		AND kind IN ('runner_result','runner_result_stale') ORDER BY seq DESC LIMIT 1`, task).Scan(&body)
	return body, err
}
