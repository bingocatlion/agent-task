// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

// RunnerDispatchRecord includes the stored authority and replay coordinates.
type RunnerDispatchRecord struct {
	storage.Dispatch
	AgentID, Fingerprint, ReturnTenant string
	CredentialHash                     sql.NullString `json:"-"`
}

func ReadRunnerDispatch(ctx context.Context, tx *sql.Tx, project, request string) (RunnerDispatchRecord, error) {
	var d RunnerDispatchRecord
	var snapshot string
	err := tx.QueryRowContext(ctx, `SELECT d.task_id,d.attempt,d.run_id,d.status,d.agent_id,d.fingerprint,t.title,
		d.dispatch_key,d.target_snapshot,d.execution_input,d.input_digest,d.cancel_requested,d.release_pending,d.automatic,d.credential_hash,d.return_postgres_tenant
		FROM dispatches d JOIN tasks t ON t.id=d.task_id WHERE d.project=? AND d.request_id=?`, project, request).
		Scan(&d.TaskID, &d.Attempt, &d.RunID, &d.Status, &d.AgentID, &d.Fingerprint, &d.Title, &d.Key, &snapshot, &d.Input, &d.InputDigest,
			&d.CancelRequested, &d.ReleasePending, &d.Automatic, &d.CredentialHash, &d.ReturnTenant)
	if err == nil && snapshot != "" {
		err = json.Unmarshal([]byte(snapshot), &d.Target)
	}
	return d, err
}

type RunnerReservationInsert struct {
	RunnerOutboxRef
	storage.Dispatch
	AgentID, Fingerprint string
	CredentialHash       string `json:"-"`
}

// InsertRunnerReservation saves the pinned dispatch in the task's claim transaction.
func InsertRunnerReservation(ctx context.Context, tx *sql.Tx, row RunnerReservationInsert) error {
	snapshot, err := json.Marshal(row.Target)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO dispatches
		(project,request_id,fingerprint,task_id,attempt,agent_id,status,dispatch_key,target_snapshot,execution_input,input_digest,automatic,credential_hash)
		VALUES(?,?,?,?,?,?,'submitting',?,?,?,?,?,?)`, row.Project, row.RequestID, row.Fingerprint, row.TaskID, row.Attempt, row.AgentID,
		row.Key, string(snapshot), row.Input, row.InputDigest, row.Automatic, row.CredentialHash)
	return err
}

func UpdateRunnerStatus(ctx context.Context, tx *sql.Tx, ref RunnerOutboxRef, status, run, directObservation string) error {
	_, err := tx.ExecContext(ctx, `UPDATE dispatches SET status=?,run_id=?,direct_progress_observation_id=NULLIF(?,'')
		WHERE project=? AND request_id=?`, status, run, directObservation, ref.Project, ref.RequestID)
	return err
}

// HasDirectRunnerProgress confirms a direct update, including same-run renewals.
func HasDirectRunnerProgress(ctx context.Context, tx *sql.Tx, ref RunnerOutboxRef, agent, status, run, observation string) (bool, error) {
	var found bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM dispatches
		WHERE project=? AND request_id=? AND agent_id=? AND status=? AND run_id=?
		AND cancel_requested=0 AND direct_progress_observation_id=?)`, ref.Project, ref.RequestID, agent, status, run, observation).
		Scan(&found)
	return found, err
}

func CheckRunnerTaskLease(ctx context.Context, tx *sql.Tx, d RunnerDispatchRecord, now int64) error {
	var live int
	return tx.QueryRowContext(ctx, `SELECT 1 FROM tasks WHERE id=? AND status='doing'
		AND claimed_by=? AND attempt=? AND lease_until>?`, d.TaskID, d.AgentID, d.Attempt, now).Scan(&live)
}

func RequestRunnerCancellation(ctx context.Context, tx *sql.Tx, project, request string) error {
	_, err := tx.ExecContext(ctx, "UPDATE dispatches SET cancel_requested=1 WHERE project=? AND request_id=?", project, request)
	return err
}

func ReadRunnerTaskState(ctx context.Context, tx *sql.Tx, task string) (status string, attempt int, err error) {
	err = tx.QueryRowContext(ctx, "SELECT status,attempt FROM tasks WHERE id=?", task).Scan(&status, &attempt)
	return
}

func RequeueRunnerTask(ctx context.Context, tx *sql.Tx, task string) error {
	_, err := tx.ExecContext(ctx, "UPDATE tasks SET status='todo' WHERE id=?", task)
	return err
}

// ReadRunnerObservationAuthority reads the matching attempt and its live authority together.
func ReadRunnerObservationAuthority(ctx context.Context, tx *sql.Tx, project string, d RunnerDispatchRecord, now int64) (current, active bool, err error) {
	err = tx.QueryRowContext(ctx, `SELECT status='doing' AND attempt=? AND coalesce(claimed_by,'')=?,
		coalesce(lease_until>?,0) AND EXISTS(SELECT 1 FROM agents a JOIN agent_credential_access c ON `+runnerCredentialCondition+` WHERE a.id=?)
		FROM tasks WHERE id=?`, d.Attempt, d.AgentID, now, d.CredentialHash, project, now, d.AgentID, d.TaskID).Scan(&current, &active)
	return
}

func UpdateRunnerObservation(ctx context.Context, tx *sql.Tx, project, request string, d storage.Dispatch) error {
	_, err := tx.ExecContext(ctx, `UPDATE dispatches SET status=?,run_id=?,release_pending=?,direct_progress_observation_id=NULL
		WHERE project=? AND request_id=?`,
		d.Status, d.RunID, d.ReleasePending, project, request)
	return err
}

func ReleaseRunnerTaskOccupancy(ctx context.Context, tx *sql.Tx, d RunnerDispatchRecord) (bool, error) {
	result, err := tx.ExecContext(ctx, `UPDATE tasks SET status='blocked',claimed_by=NULL,claim_token=NULL,lease_until=NULL
		WHERE id=? AND status='doing' AND attempt=? AND claimed_by=?`, d.TaskID, d.Attempt, d.AgentID)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func ResolveRunnerRelease(ctx context.Context, tx *sql.Tx, project, request string) error {
	_, err := tx.ExecContext(ctx, "UPDATE dispatches SET release_pending=0 WHERE project=? AND request_id=?", project, request)
	return err
}

// RevokeAgentRunnerDispatches records cancellation and audit in the caller's revocation transaction.
func RevokeAgentRunnerDispatches(ctx context.Context, tx *sql.Tx, owner, agent string, now int64) error {
	const pending = `agent_id=? AND dispatch_key GLOB '` + storage.KeyedDispatchPrefix + `*'
		AND status IN ('submitting','running','unresolved') AND cancel_requested=0`
	if _, err := tx.ExecContext(ctx, `INSERT INTO events(project,task_id,actor,kind,status,created)
		SELECT project,task_id,?,'dispatch_authority_revoked',status,? FROM dispatches WHERE `+pending, owner, now, agent); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, "UPDATE dispatches SET cancel_requested=1 WHERE "+pending, agent)
	return err
}
