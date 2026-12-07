// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

const pendingDispatchStatus = `(d.release_pending=1 OR d.status IN ('submitting','running','unresolved'))`
const activeTaskDispatch = `EXISTS (
	SELECT 1 FROM dispatches d WHERE d.task_id=t.id AND d.attempt=t.attempt AND ` + pendingDispatchStatus + `
)`
const noPendingKeyedDispatch = `NOT EXISTS (
	SELECT 1 FROM dispatches d WHERE d.task_id=t.id AND d.attempt=t.attempt
	AND d.dispatch_key GLOB '` + storage.KeyedDispatchPrefix + `*'
	AND ` + pendingDispatchStatus + `
)`

// ReapExpiredTaskLeases selects and releases expired manual leases in the same transaction.
// A platform run may still be active when the dispatching Agent is offline.
func ReapExpiredTaskLeases(ctx context.Context, tx *sql.Tx, project string, now int64, batch string) (int64, error) {
	const expired = `status='doing' AND lease_until<=? AND (?='' OR project=?) AND ` + noPendingKeyedDispatch
	_, err := tx.ExecContext(ctx, `INSERT INTO task_notes(task_id,author,kind,body,created)
		SELECT id,'system','lease_expired',
		  CASE WHEN attempt>=? THEN 'Lease expired; retry limit reached.' ELSE 'Lease expired; the task is available for recovery.' END,
		  ? FROM tasks t WHERE `+expired,
		storage.MaxTaskAttempts, now, now, project, project)
	if err != nil {
		return 0, err
	}
	eventResult, err := tx.ExecContext(ctx, `INSERT INTO events(project,task_id,actor,kind,status,created)
		SELECT project,id,'system','lease_expired',CASE WHEN attempt>=? THEN 'blocked' ELSE 'todo' END,?
		FROM tasks t WHERE `+expired, storage.MaxTaskAttempts, now, now, project, project)
	if err != nil {
		return 0, err
	}
	if err := markExpiryBatch(ctx, tx, eventResult, batch); err != nil {
		return 0, err
	}
	res, err := tx.ExecContext(ctx, `UPDATE tasks AS t SET status=CASE WHEN attempt>=? THEN 'blocked' ELSE 'todo' END,
		claimed_by=NULL,claim_token=NULL,lease_until=NULL
		WHERE `+expired, storage.MaxTaskAttempts, now, project, project)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ClaimableTaskID reads the first eligible task under the caller's SQLite write lock.
func ClaimableTaskID(ctx context.Context, tx *sql.Tx, selection storage.TaskClaimCommand, agent string, now int64) (string, error) {
	labels, err := json.Marshal(selection.Labels)
	if err != nil {
		return "", err
	}
	var id string
	err = tx.QueryRowContext(ctx, `SELECT t.id FROM tasks t JOIN projects p ON p.id=t.project
		WHERE t.project=? AND (?='' OR t.change_key=?) AND (?='' OR t.id=?) AND t.status='todo' AND t.human_only=0
		  AND NOT EXISTS (
		    SELECT 1 FROM json_each(?) wanted WHERE NOT EXISTS (
		      SELECT 1 FROM json_each(t.labels) label WHERE label.value=wanted.value
		    )
		  )
		  AND `+noPendingKeyedDispatch+`
		  AND (t.preferred_agent IS NULL OR t.preferred_agent=? OR t.preferred_until<=? OR NOT EXISTS (
		    SELECT 1 FROM agent_credential_access c WHERE c.agent_id=t.preferred_agent AND c.project=t.project
		      AND c.expires>? AND c.reviewer=0 AND c.scope IN ('write','admin')
		      AND (c.permission_policy='' OR EXISTS (SELECT 1 FROM json_each(NULLIF(c.permission_policy,'')) grant_item
			WHERE json_extract(grant_item.value,'$.resource')='task' AND json_extract(grant_item.value,'$.resource_id')=t.id
			AND json_extract(grant_item.value,'$.action')='claim'))
		  ))
		  AND NOT EXISTS (
		    SELECT 1 FROM task_deps d JOIN tasks dep ON dep.id=d.prerequisite
		    WHERE d.task_id=t.id AND d.enabled=1 AND NOT `+dependencySatisfied+`
		  )
		ORDER BY CASE WHEN t.preferred_agent=? AND t.preferred_until>? THEN 0 ELSE 1 END,
		    t.priority DESC,CASE WHEN t.attempt>0 THEN 0 ELSE 1 END,t.position,t.id LIMIT 1`,
		selection.Project, selection.Change, selection.Change, selection.TaskID, selection.TaskID, string(labels),
		agent, now, now, agent, now).Scan(&id)
	return id, err
}

// TaskDispatchActive reports whether a task still has an unsettled execution.
func TaskDispatchActive(ctx context.Context, tx *sql.Tx, project, id string) (bool, error) {
	var active bool
	err := tx.QueryRowContext(ctx, "SELECT "+activeTaskDispatch+" FROM tasks t WHERE t.id=? AND t.project=?", id, project).Scan(&active)
	return active, err
}

// SetTaskClaim records a lease for a candidate selected under the same write lock.
func SetTaskClaim(ctx context.Context, tx *sql.Tx, id, agent, tokenDigest string, expires int64) error {
	_, err := tx.ExecContext(ctx, `UPDATE tasks SET status='doing',attempt=attempt+1,lease_generation=lease_generation+1,
		claimed_by=?,claim_token=?,lease_until=?,preferred_agent=NULL,preferred_until=NULL WHERE id=?`,
		agent, tokenDigest, expires, id)
	return err
}
