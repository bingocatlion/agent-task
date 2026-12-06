// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

// RunnerOutboxRef identifies the reservation that owns an embedded outbox row.
type RunnerOutboxRef struct {
	Project   string
	RequestID string
}

// Reservations from SQL 040 and earlier used the then-current primary token.
const runnerCredentialCondition = `c.agent_id=a.id AND c.token_hash=COALESCE(?,a.token_hash) AND c.project=?
	AND c.expires>? AND c.reviewer=0 AND c.scope IN ('write','admin') AND c.channel IN ('both','rest') AND c.permission_policy=''`

// InsertRunnerOutbox pins the generation used for an automatic reservation in the same transaction.
func InsertRunnerOutbox(ctx context.Context, tx *sql.Tx, ref RunnerOutboxRef, platform string, policyVersion int64) error {
	if policyVersion > 0 {
		_, err := tx.ExecContext(ctx, `INSERT INTO runner_dispatch_outbox(project,request_id,platform_url,auto_policy_version) VALUES(?,?,?,?)`,
			ref.Project, ref.RequestID, platform, policyVersion)
		return err
	}
	_, err := tx.ExecContext(ctx, "INSERT INTO runner_dispatch_outbox(project,request_id,platform_url) VALUES(?,?,?)",
		ref.Project, ref.RequestID, platform)
	return err
}

// RunnerOutboxPolicyVersion reads the generation pinned by the reservation.
func RunnerOutboxPolicyVersion(ctx context.Context, tx *sql.Tx, ref RunnerOutboxRef) (int64, error) {
	var version int64
	err := tx.QueryRowContext(ctx, `SELECT auto_policy_version FROM runner_dispatch_outbox WHERE project=? AND request_id=?`,
		ref.Project, ref.RequestID).Scan(&version)
	return version, err
}

func ListPendingRunnerOutbox(ctx context.Context, db *sql.DB, platform string, now int64) ([]RunnerOutboxRef, error) {
	rows, err := db.QueryContext(ctx, `SELECT project,request_id FROM runner_dispatch_outbox
		WHERE platform_url=? AND claim_until<=? ORDER BY claim_until,project,request_id`, platform, now)
	if err != nil {
		return nil, err
	}
	var pending []RunnerOutboxRef
	for rows.Next() {
		var ref RunnerOutboxRef
		if err := rows.Scan(&ref.Project, &ref.RequestID); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		pending = append(pending, ref)
	}
	return pending, rows.Err()
}

func ReadRunnerOutboxAuthority(ctx context.Context, tx *sql.Tx, project string, d RunnerDispatchRecord, now int64) (storage.RuntimeActor, string, error) {
	actor := storage.RuntimeActor{ID: d.AgentID, Project: project}
	var digest string
	err := tx.QueryRowContext(ctx, `SELECT c.name,c.scope,c.reviewer,c.token_hash FROM agents a
		JOIN tasks t ON t.id=? AND t.status='doing' AND t.claimed_by=a.id AND t.attempt=? AND t.lease_until>?
		JOIN agent_credential_access c ON `+runnerCredentialCondition+` WHERE a.id=?`,
		d.TaskID, d.Attempt, now, d.CredentialHash, project, now, d.AgentID).
		Scan(&actor.Name, &actor.Scope, &actor.Reviewer, &digest)
	return actor, digest, err
}

func ClaimRunnerOutbox(ctx context.Context, tx *sql.Tx, ref RunnerOutboxRef, platform, claim string, now, until int64) (bool, error) {
	result, err := tx.ExecContext(ctx, `UPDATE runner_dispatch_outbox SET claim_id=?,claim_until=?
		WHERE project=? AND request_id=? AND platform_url=? AND claim_until<=?`, claim, until, ref.Project, ref.RequestID, platform, now)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

// ReleaseRunnerOutbox clears only the original lease in the caller's transaction.
func ReleaseRunnerOutbox(ctx context.Context, tx *sql.Tx, ref RunnerOutboxRef, claim string) error {
	_, err := tx.ExecContext(ctx, `UPDATE runner_dispatch_outbox SET claim_id='',claim_until=0
		WHERE project=? AND request_id=? AND claim_id=?`, ref.Project, ref.RequestID, claim)
	return err
}

// HasRunnerOutboxClaim checks whether an ambiguous release still owns the outbox slot.
func HasRunnerOutboxClaim(ctx context.Context, tx *sql.Tx, ref RunnerOutboxRef, claim string) (bool, error) {
	var found bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM runner_dispatch_outbox
		WHERE project=? AND request_id=? AND claim_id=?)`, ref.Project, ref.RequestID, claim).Scan(&found)
	return found, err
}

func RunnerOutboxClaimCurrent(ctx context.Context, tx *sql.Tx, ref RunnerOutboxRef, claim string, now int64) (bool, error) {
	var current bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM runner_dispatch_outbox
		WHERE project=? AND request_id=? AND claim_id=? AND claim_until>?)`, ref.Project, ref.RequestID, claim, now).Scan(&current)
	return current, err
}

// SaveRunnerOutboxProgress records the last observation in the current write transaction.
func SaveRunnerOutboxProgress(ctx context.Context, tx *sql.Tx, ref RunnerOutboxRef, observation string) error {
	_, err := tx.ExecContext(ctx, `UPDATE runner_dispatch_outbox SET progress_observation_id=?
		WHERE project=? AND request_id=?`, observation, ref.Project, ref.RequestID)
	return err
}

// HasRunnerOutboxProgress checks the original observation in the caller's read snapshot.
func HasRunnerOutboxProgress(ctx context.Context, tx *sql.Tx, ref RunnerOutboxRef, observation string) (bool, error) {
	var found bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM runner_dispatch_outbox
		WHERE project=? AND request_id=? AND progress_observation_id=?)`, ref.Project, ref.RequestID, observation).Scan(&found)
	return found, err
}

func CompleteRunnerOutbox(ctx context.Context, tx *sql.Tx, project, request string) error {
	_, err := tx.ExecContext(ctx, "DELETE FROM runner_dispatch_outbox WHERE project=? AND request_id=?", project, request)
	return err
}
