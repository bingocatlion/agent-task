// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
)

// AppendTaskNote records activity in the caller's transaction.
func AppendTaskNote(ctx context.Context, tx *sql.Tx, task, author, kind, body string, at int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO task_notes(task_id,author,kind,body,created) VALUES(?,?,?,?,?)`,
		task, author, kind, body, at)
	return err
}

// ActiveTaskLease reports whether the inspected holder still has a usable lease.
func ActiveTaskLease(ctx context.Context, tx *sql.Tx, project, task, agent, tokenDigest string, generation, now int64) (bool, error) {
	var active bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM tasks WHERE id=? AND project=? AND status='doing'
		AND claimed_by=? AND claim_token=? AND lease_until>? AND (?=0 OR lease_generation=?))`,
		task, project, agent, tokenDigest, now, generation, generation).Scan(&active)
	return active, err
}

// ExtendTaskLease records the later of the stored deadline and the new one.
func ExtendTaskLease(ctx context.Context, tx *sql.Tx, task string, deadline int64) error {
	_, err := tx.ExecContext(ctx, "UPDATE tasks SET lease_until=MAX(lease_until,?) WHERE id=?", deadline, task)
	return err
}

// SaveTaskCheckpoint writes the current value and the next history entry in the caller's transaction.
func SaveTaskCheckpoint(ctx context.Context, tx *sql.Tx, task, agent, payload string, now int64) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO snapshots(task_id,author,payload,updated) VALUES(?,?,?,?)
		ON CONFLICT(task_id) DO UPDATE SET author=excluded.author,payload=excluded.payload,updated=excluded.updated`,
		task, agent, payload, now); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO task_snapshot_versions(task_id,version,author,payload,updated)
		VALUES(?,(SELECT COALESCE(MAX(version),0)+1 FROM task_snapshot_versions WHERE task_id=?),?,?,?)`,
		task, task, agent, payload, now)
	return err
}

// HasRecentTaskProgress reports whether an Agent already wrote progress in the supplied interval.
func HasRecentTaskProgress(ctx context.Context, tx *sql.Tx, task, agent string, since int64) (bool, error) {
	var recent bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM task_notes
		WHERE task_id=? AND author=? AND kind='progress' AND created>?)`, task, agent, since).Scan(&recent)
	return recent, err
}

type TaskLifecycle struct {
	Version, Generation int64
	Status              string
	HumanOnly           bool
}

func ReadTaskLifecycle(ctx context.Context, tx *sql.Tx, project, task string) (TaskLifecycle, error) {
	var row TaskLifecycle
	err := tx.QueryRowContext(ctx, `SELECT version,lease_generation,status,human_only
		FROM tasks WHERE project=? AND id=?`, project, task).
		Scan(&row.Version, &row.Generation, &row.Status, &row.HumanOnly)
	return row, err
}

func ReleaseTaskLease(ctx context.Context, tx *sql.Tx, project, task string) error {
	_, err := tx.ExecContext(ctx, `UPDATE tasks SET status='todo',claimed_by=NULL,claim_token=NULL,lease_until=NULL
		WHERE project=? AND id=?`, project, task)
	return err
}

// FinishTaskAttempt preserves the historical attempt-based revision when the return counter is NULL.
func FinishTaskAttempt(ctx context.Context, tx *sql.Tx, task, submitter, status string) error {
	_, err := tx.ExecContext(ctx, `UPDATE tasks SET status=?,submitted_by=?,claimed_by=NULL,claim_token=NULL,lease_until=NULL,
		return_submission_revision=return_submission_revision+CASE WHEN ?='review' THEN 1 ELSE 0 END WHERE id=?`,
		status, submitter, status, task)
	return err
}

func ReadHeldTaskLeaseDeadline(ctx context.Context, tx *sql.Tx, project, task, holder string, generation, now int64) (int64, error) {
	var until int64
	err := tx.QueryRowContext(ctx, `SELECT lease_until FROM tasks
		WHERE project=? AND id=? AND status='doing' AND claimed_by=? AND lease_generation=? AND lease_until>?`,
		project, task, holder, generation, now).Scan(&until)
	return until, err
}

func SaveTaskRecoveryTicket(ctx context.Context, tx *sql.Tx, task, digest string, generation, expires int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO task_lease_recoveries(task_id,generation,recovery_hash,expires,consumed)
		VALUES(?,?,?,?,0) ON CONFLICT(task_id) DO UPDATE SET
		generation=excluded.generation,recovery_hash=excluded.recovery_hash,expires=excluded.expires,consumed=0`,
		task, generation, digest, expires)
	return err
}

type TaskRecoveryState struct {
	TicketGeneration, CurrentGeneration int64
	TokenDigest                         string
	Consumed                            bool
}

func ReadTaskRecoveryState(ctx context.Context, tx *sql.Tx, project, task, holder, recoveryDigest string, now int64) (TaskRecoveryState, error) {
	var state TaskRecoveryState
	err := tx.QueryRowContext(ctx, `SELECT r.generation,r.consumed,t.lease_generation,t.claim_token
		FROM task_lease_recoveries r JOIN tasks t ON t.id=r.task_id
		WHERE t.project=? AND t.id=? AND t.status='doing' AND t.claimed_by=? AND t.lease_until>?
		  AND r.expires>? AND r.recovery_hash=?`, project, task, holder, now, now, recoveryDigest).
		Scan(&state.TicketGeneration, &state.Consumed, &state.CurrentGeneration, &state.TokenDigest)
	return state, err
}

// RotateTaskLease consumes the recovery ticket and advances the lease generation in the caller's transaction.
func RotateTaskLease(ctx context.Context, tx *sql.Tx, project, task, tokenDigest string) error {
	if _, err := tx.ExecContext(ctx, `UPDATE tasks SET claim_token=?,lease_generation=lease_generation+1,version=version+1
		WHERE project=? AND id=?`, tokenDigest, project, task); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, "UPDATE task_lease_recoveries SET consumed=1 WHERE task_id=?", task)
	return err
}
