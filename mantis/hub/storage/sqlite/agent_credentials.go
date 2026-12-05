// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

// PrimaryCredential identifies the current primary, including disabled or expired credentials.
type PrimaryCredential struct {
	storage.RuntimeCredentialMetadata
	AgentDisabled bool
	TokenRevoked  bool
}

// ReadPrimaryCredential reads the principal and primary token under the caller's transaction.
func ReadPrimaryCredential(ctx context.Context, tx *sql.Tx, agent string) (PrimaryCredential, error) {
	var out PrimaryCredential
	var expires int64
	out.Actor.ID = agent
	err := tx.QueryRowContext(ctx, `SELECT a.project,a.name,a.scope,a.reviewer,c.token_id,c.generation,c.expires,
		a.revoked IS NOT NULL,c.revoked IS NOT NULL
		FROM agents a JOIN agent_credentials c ON c.agent_id=a.id AND c.token_hash=a.token_hash WHERE a.id=?`, agent).
		Scan(&out.Actor.Project, &out.Actor.Name, &out.Actor.Scope, &out.Actor.Reviewer, &out.TokenID, &out.Generation, &expires,
			&out.AgentDisabled, &out.TokenRevoked)
	out.Expires = time.UnixMilli(expires).UTC()
	return out, err
}

// CreatedPrimaryCredentialActive rejects superseded, expired and role-changed credentials.
func CreatedPrimaryCredentialActive(ctx context.Context, tx *sql.Tx, prior storage.RuntimeIssuedCredential, digest string, at int64) (bool, error) {
	var active bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM agent_credential_access c JOIN agents a ON a.id=c.agent_id AND a.token_hash=c.token_hash
		WHERE c.agent_id=? AND c.project=? AND c.scope=? AND c.reviewer=? AND c.token_hash=? AND c.expires>?
		AND c.channel='both' AND a.name=?)`, prior.Actor.ID, prior.Actor.Project, prior.Actor.Scope,
		prior.Actor.Reviewer, digest, at, prior.Actor.Name).Scan(&active)
	return active, err
}

// CredentialInsert carries the persisted token identity and digest.
type CredentialInsert struct {
	TokenID, TokenDigest string
	ExpiryMillis         int64
}

func nextCredentialGeneration(ctx context.Context, tx *sql.Tx, agent string) (int64, error) {
	var generation int64
	err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(generation),0)+1 FROM agent_credentials WHERE agent_id=?", agent).Scan(&generation)
	return generation, err
}

// RotatePrimaryCredential maintains the grace token, retires older primaries and installs the new primary.
func RotatePrimaryCredential(ctx context.Context, tx *sql.Tx, agent string, next CredentialInsert, graceID string, graceExpiry, at int64) (int64, error) {
	if graceID != "" {
		if _, err := tx.ExecContext(ctx, "UPDATE agent_credentials SET expires=? WHERE token_id=?", graceExpiry, graceID); err != nil {
			return 0, err
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE agent_credentials SET revoked=?
		WHERE agent_id=? AND token_id<>? AND revoked IS NULL AND independent=0`, at, agent, graceID); err != nil {
		return 0, err
	}
	generation, err := nextCredentialGeneration(ctx, tx, agent)
	if err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO agent_credentials(token_id,agent_id,token_hash,generation,expires)
		VALUES(?,?,?,?,?)`, next.TokenID, agent, next.TokenDigest, generation, next.ExpiryMillis); err != nil {
		return 0, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE agents SET token_hash=?,expires=?,revoked=NULL,last_used=NULL WHERE id=?`,
		next.TokenDigest, next.ExpiryMillis, agent)
	return generation, err
}

// RenewPrimaryCredential updates the primary expiry through the existing synchronization trigger.
func RenewPrimaryCredential(ctx context.Context, tx *sql.Tx, agent string, expiry int64) error {
	_, err := tx.ExecContext(ctx, "UPDATE agents SET expires=? WHERE id=?", expiry, agent)
	return err
}

// IndependentCredentialInsert describes a token bound to one project and policy.
type IndependentCredentialInsert struct {
	CredentialInsert
	Project, Label, Channel, PermissionPolicy string
}

// InsertIndependentCredential assigns the next generation in the caller's write transaction.
func InsertIndependentCredential(ctx context.Context, tx *sql.Tx, agent string, next IndependentCredentialInsert) (int64, error) {
	generation, err := nextCredentialGeneration(ctx, tx, agent)
	if err != nil {
		return 0, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO agent_credentials(token_id,agent_id,token_hash,generation,expires,independent,label,channel,project,permission_policy)
		VALUES(?,?,?,?,?,1,?,?,?,?)`, next.TokenID, agent, next.TokenDigest, generation, next.ExpiryMillis,
		next.Label, next.Channel, next.Project, next.PermissionPolicy)
	return generation, err
}

// IndependentCredentialActive checks whether an issuance receipt can still be returned.
func IndependentCredentialActive(ctx context.Context, tx *sql.Tx, agent, tokenID, digest, project string, generation, at int64) (bool, error) {
	var active bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM agent_credentials
		WHERE agent_id=? AND token_id=? AND token_hash=? AND generation=? AND project=?
		AND independent=1 AND revoked IS NULL AND expires>?)`, agent, tokenID, digest, generation, project, at).Scan(&active)
	return active, err
}

// ListAgentCredentials reads one bounded descending page including a lookahead item.
func ListAgentCredentials(ctx context.Context, tx *sql.Tx, agent string, before int64, now time.Time) ([]storage.AgentCredentialRecord, error) {
	rows, err := tx.QueryContext(ctx, `SELECT token_id,generation,label,channel,COALESCE(c.project,a.project),independent,c.expires,c.revoked,c.last_used,c.permission_policy
		FROM agent_credentials c JOIN agents a ON a.id=c.agent_id WHERE agent_id=? AND (?=0 OR generation<?) ORDER BY generation DESC LIMIT ?`,
		agent, before, before, storage.AgentCredentialPageSize+1)
	if err != nil {
		return nil, err
	}
	items := []storage.AgentCredentialRecord{}
	for rows.Next() {
		var item storage.AgentCredentialRecord
		var policy string
		var expires int64
		var revoked, lastUsed sql.NullInt64
		if err := rows.Scan(&item.TokenID, &item.Generation, &item.Label, &item.Channel, &item.Project, &item.Independent, &expires, &revoked, &lastUsed, &policy); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		if item.Permissions, err = storage.CredentialPermissions(policy); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		item.Expires = time.UnixMilli(expires).UTC()
		if revoked.Valid {
			at := time.UnixMilli(revoked.Int64).UTC()
			item.Revoked = &at
		}
		if lastUsed.Valid {
			at := time.UnixMilli(lastUsed.Int64).UTC()
			item.LastUsed = &at
		}
		item.SetState(now)
		items = append(items, item)
	}
	return items, rows.Err()
}

// ReadCredentialRevocation resolves the token's project and current revocation state.
func ReadCredentialRevocation(ctx context.Context, tx *sql.Tx, agent, tokenID, home string) (string, bool, error) {
	var project string
	var revoked bool
	err := tx.QueryRowContext(ctx, `SELECT COALESCE(project,?),revoked IS NOT NULL FROM agent_credentials WHERE agent_id=? AND token_id=?`,
		home, agent, tokenID).Scan(&project, &revoked)
	return project, revoked, err
}

// RevokeAgentCredential records the revocation in the caller's transaction.
func RevokeAgentCredential(ctx context.Context, tx *sql.Tx, agent, tokenID string, at int64) error {
	_, err := tx.ExecContext(ctx, "UPDATE agent_credentials SET revoked=? WHERE agent_id=? AND token_id=?", at, agent, tokenID)
	return err
}
