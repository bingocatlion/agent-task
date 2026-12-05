// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
)

// InsertEnrollment stores an invitation digest and its designated flow.
func InsertEnrollment(ctx context.Context, db writeExecutor, project, scope, digest string, expires int64, approval bool) (bool, error) {
	result, err := db.ExecContext(ctx, `INSERT INTO enrollments(code_hash,project,scope,expires,approval_required)
		SELECT ?,id,?,?,? FROM projects WHERE id=?`, digest, scope, expires, approval, project)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count != 0, err
}

// EnrollmentAvailable checks the current invitation row before recovering a saved code.
func EnrollmentAvailable(ctx context.Context, tx *sql.Tx, project, scope, digest string, approval bool, now int64) (bool, error) {
	var active bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM enrollments WHERE code_hash=? AND project=?
		AND scope=? AND approval_required=? AND used IS NULL AND expires>?)`, digest, project, scope, approval, now).Scan(&active)
	return active, err
}

// ConsumeEnrollment atomically spends an invitation in its designated flow.
func ConsumeEnrollment(ctx context.Context, tx *sql.Tx, digest string, approval bool, now int64) (project, scope string, err error) {
	err = tx.QueryRowContext(ctx, `UPDATE enrollments SET used=? WHERE code_hash=? AND used IS NULL AND expires>? AND approval_required=?
		RETURNING project,scope`, now, digest, now, approval).Scan(&project, &scope)
	return
}

// RegistrationInvitationProject identifies the approval invitation even after consumption.
func RegistrationInvitationProject(ctx context.Context, tx *sql.Tx, digest string) (string, error) {
	var project string
	err := tx.QueryRowContext(ctx, "SELECT project FROM enrollments WHERE code_hash=? AND approval_required=1", digest).Scan(&project)
	return project, err
}

func ReadDirectEnrollment(ctx context.Context, tx *sql.Tx, digest string, at int64) (project, scope string, used bool, err error) {
	err = tx.QueryRowContext(ctx, `SELECT project,scope,used IS NOT NULL FROM enrollments
		WHERE code_hash=? AND approval_required=0 AND expires>?`, digest, at).Scan(&project, &scope, &used)
	return
}

// InsertPendingRegistration records a reference and proof digest in the submission transaction.
func InsertPendingRegistration(ctx context.Context, tx *sql.Tx, id, project, name, scope, proofDigest string, now, expires int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO agent_registrations(id,project,name,scope,proof_hash,state,created,expires,updated)
		VALUES(?,?,?,?,?,'pending',?,?,?)`, id, project, name, scope, proofDigest, now, expires, now)
	return err
}

// RegistrationPrimaryCredentialActive checks the current primary and its original project grant.
func RegistrationPrimaryCredentialActive(ctx context.Context, tx *sql.Tx, project, agent, scope, digest string, at int64) (bool, error) {
	var active bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM agent_credential_access c JOIN agents a ON a.id=c.agent_id AND a.token_hash=c.token_hash
		WHERE c.agent_id=? AND c.project=? AND c.scope=? AND c.token_hash=? AND c.expires>?
			AND c.channel='both' AND NOT c.reviewer)`, agent, project, scope, digest, at).Scan(&active)
	return active, err
}
