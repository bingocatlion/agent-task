// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// credentialLockNamespace reserves the two-integer advisory-lock class for Agent credentials.
const credentialLockNamespace = 0x4d435244

type credentialTarget struct {
	actor    storage.RuntimeActor
	ownerID  string
	disabled bool
	home     string
	key      storage.ProjectKey
	at       time.Time
}

type runtimeToken struct {
	id         string
	generation int64
	expires    time.Time
	revoked    bool
}

// lockCredentialTarget orders administrative changes for one Agent across Hub instances.
// Token locks are acquired before the project lock, in the same order as protected commands.
func lockCredentialTarget(ctx context.Context, tx pgx.Tx, in storage.RuntimeCredentialChange) (credentialTarget, error) {
	owner, err := requireRuntimeOwner(ctx, tx, in.Tenant, in.OwnerCredential)
	if err != nil {
		return credentialTarget{}, err
	}
	if owner.ID == in.AgentID {
		return credentialTarget{}, claimFault("FORBIDDEN", "The runtime Owner is managed by the service configuration.")
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2 || chr(31) || $3))`,
		credentialLockNamespace, in.Tenant, in.AgentID); err != nil {
		return credentialTarget{}, err
	}
	target := credentialTarget{ownerID: owner.ID, actor: storage.RuntimeActor{ID: in.AgentID}, key: storage.ProjectKey{Tenant: in.Tenant}}
	err = tx.QueryRow(ctx, `SELECT a.name,a.disabled_at IS NOT NULL,COALESCE(a.home_project,''),
		COALESCE(target.project_id,''),COALESCE(g.scope,''),COALESCE(g.reviewer,false)
		FROM mantis.agents a
		LEFT JOIN mantis.agent_tokens token ON (token.tenant_id,token.agent_id,token.token_id)=(a.tenant_id,a.id,$4)
		CROSS JOIN LATERAL (SELECT COALESCE(NULLIF($3,''),token.project_id,a.home_project) AS project_id) target
		LEFT JOIN mantis.project_grants g ON (g.tenant_id,g.agent_id,g.project_id)=(a.tenant_id,a.id,target.project_id)
			AND NOT g.is_owner AND g.enabled
		WHERE a.tenant_id=$1 AND a.id=$2`, in.Tenant, in.AgentID, in.Project, in.TokenID).
		Scan(&target.actor.Name, &target.disabled, &target.home, &target.actor.Project, &target.actor.Scope, &target.actor.Reviewer)
	if errors.Is(err, pgx.ErrNoRows) {
		return credentialTarget{}, claimFault("NOT_FOUND", "Agent not found.")
	}
	if err != nil {
		return credentialTarget{}, err
	}
	rows, err := tx.Query(ctx, `SELECT token_id FROM mantis.agent_tokens
		WHERE tenant_id=$1 AND agent_id=$2 AND revoked_at IS NULL AND ($3='' OR token_id=$3)
		ORDER BY token_id FOR UPDATE`, in.Tenant, in.AgentID, in.TokenID)
	if err != nil {
		return credentialTarget{}, err
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return credentialTarget{}, err
	}
	target.key.Project = target.actor.Project
	if target.key.Project == "" {
		// Permit revoking a legacy identity that has no project grant.
		err = tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&target.at)
		return target, err
	}
	_, target.at, err = lockTaskProject(ctx, tx, target.key)
	return target, err
}

// latestRuntimeToken reads the newest stored generation, including expired or revoked tokens.
func latestRuntimeToken(ctx context.Context, tx pgx.Tx, in storage.RuntimeCredentialChange) (runtimeToken, error) {
	var row runtimeToken
	err := tx.QueryRow(ctx, `SELECT token_id,generation,expires_at,revoked_at IS NOT NULL FROM mantis.agent_tokens
		WHERE tenant_id=$1 AND agent_id=$2 AND NOT independent ORDER BY generation DESC LIMIT 1`, in.Tenant, in.AgentID).
		Scan(&row.id, &row.generation, &row.expires, &row.revoked)
	if errors.Is(err, pgx.ErrNoRows) {
		return runtimeToken{}, nil
	}
	return row, err
}

func nextRuntimeTokenGeneration(ctx context.Context, tx pgx.Tx, in storage.RuntimeCredentialChange) (int64, error) {
	var generation int64
	err := tx.QueryRow(ctx, "SELECT COALESCE(MAX(generation),0)+1 FROM mantis.agent_tokens WHERE tenant_id=$1 AND agent_id=$2",
		in.Tenant, in.AgentID).Scan(&generation)
	return generation, err
}

// RotateRuntimeAgent replaces the current credential and can preserve one unexpired predecessor.
func (s *Schema) RotateRuntimeAgent(ctx context.Context, in storage.RuntimeCredentialChange) (storage.RuntimeCredentialRotation, error) {
	return s.rotateRuntimeAgentOn(ctx, s.pool, in)
}

func (s *Schema) rotateRuntimeAgentOn(ctx context.Context, writer transactionStarter, in storage.RuntimeCredentialChange) (storage.RuntimeCredentialRotation, error) {
	if in.RequestID != "" && !identifier.MatchString(in.RequestID) {
		return storage.RuntimeCredentialRotation{}, claimFault("VALIDATION", "Supply a valid request ID.")
	}
	return runKeyedCredentialCommand(ctx, s, writer, in.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.RuntimeCredentialRotation, error) {
		target, err := lockCredentialTarget(ctx, tx, in)
		if err != nil {
			return storage.RuntimeCredentialRotation{}, err
		}
		if target.actor.Scope == "" {
			return storage.RuntimeCredentialRotation{}, claimFault("CONFLICT", "This Agent has no project grant.")
		}
		current, err := latestRuntimeToken(ctx, tx, in)
		if err != nil {
			return storage.RuntimeCredentialRotation{}, err
		}
		activeTokenID := ""
		if !target.disabled && !current.revoked && current.expires.After(target.at) {
			activeTokenID = current.id
		}
		return in.RecordRotation(ctx, target.key.Project, receipts, storage.CredentialRotationKey(in.OwnerCredential), activeTokenID, func() (storage.RuntimeCredentialRotation, error) {
			return rotateRuntimeCredential(ctx, tx, in, target, current, activeTokenID)
		})
	})
}

func rotateRuntimeCredential(ctx context.Context, tx pgx.Tx, in storage.RuntimeCredentialChange, target credentialTarget,
	current runtimeToken, activeTokenID string) (storage.RuntimeCredentialRotation, error) {
	var zero storage.RuntimeCredentialRotation
	generation, err := nextRuntimeTokenGeneration(ctx, tx, in)
	if err != nil {
		return zero, err
	}
	tokenID := generateTaskToken("token_")
	result := storage.RuntimeCredentialRotation{RuntimeCredentialMetadata: storage.RuntimeCredentialMetadata{
		Actor: target.actor, TokenID: tokenID, Generation: generation, Expires: target.at.Add(in.Lifetime),
	}, Token: in.NewCredential}
	previous := ""
	if in.Grace > 0 && activeTokenID != "" {
		previous = activeTokenID
		grace := target.at.Add(in.Grace)
		if current.expires.Before(grace) {
			grace = current.expires.UTC()
		}
		result.PreviousExpiresAt = &grace
	}
	if _, err := tx.Exec(ctx, `UPDATE mantis.agent_tokens SET
		revoked_at=CASE WHEN token_id=$4 THEN NULL ELSE $3::timestamptz END,
		expires_at=CASE WHEN token_id=$4 THEN LEAST(expires_at,$5) ELSE expires_at END
		WHERE tenant_id=$1 AND agent_id=$2 AND revoked_at IS NULL AND NOT independent`,
		in.Tenant, in.AgentID, target.at, previous, result.PreviousExpiresAt); err != nil {
		return zero, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.agent_tokens(tenant_id,token_id,agent_id,token_hash,generation,expires_at)
		VALUES($1,$2,$3,$4,$5,$6)`, in.Tenant, tokenID, in.AgentID, credentialDigest(in.NewCredential),
		result.Generation, result.Expires); err != nil {
		return zero, err
	}
	if _, err := tx.Exec(ctx, `UPDATE mantis.rule_grants SET token_id=$3
		WHERE tenant_id=$1 AND token_id=$2 AND project_id=$4`, in.Tenant, current.id, tokenID, target.key.Project); err != nil {
		return zero, err
	}
	if target.disabled {
		if _, err := tx.Exec(ctx, `UPDATE mantis.agents SET disabled_at=NULL WHERE tenant_id=$1 AND id=$2`, in.Tenant, in.AgentID); err != nil {
			return zero, err
		}
	}
	return result, writeCredentialEvent(ctx, tx, target, "agent_credential_rotated", "active")
}

// RenewRuntimeAgent extends only the newest active generation without revealing its token.
func (s *Schema) RenewRuntimeAgent(ctx context.Context, in storage.RuntimeCredentialChange) (storage.RuntimeCredentialMetadata, error) {
	return s.renewRuntimeAgentOn(ctx, s.pool, in)
}

func (s *Schema) renewRuntimeAgentOn(ctx context.Context, writer transactionStarter, in storage.RuntimeCredentialChange) (storage.RuntimeCredentialMetadata, error) {
	if in.RequestID != "" && !identifier.MatchString(in.RequestID) {
		return storage.RuntimeCredentialMetadata{}, claimFault("VALIDATION", "Supply a valid request ID.")
	}
	return runKeyedCredentialCommand(ctx, s, writer, in.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.RuntimeCredentialMetadata, error) {
		target, err := lockCredentialTarget(ctx, tx, in)
		if err != nil {
			return storage.RuntimeCredentialMetadata{}, err
		}
		return in.RecordRenewal(ctx, target.key.Project, receipts, func() (storage.RuntimeCredentialMetadata, error) {
			current, err := latestRuntimeToken(ctx, tx, in)
			if err != nil {
				return storage.RuntimeCredentialMetadata{}, err
			}
			if target.disabled || target.actor.Scope == "" || current.revoked || !current.expires.After(target.at) {
				return storage.RuntimeCredentialMetadata{}, claimFault("CONFLICT", "Renewal requires an active current credential.")
			}
			expiry := target.at.Add(in.Lifetime)
			if !expiry.After(current.expires) {
				return storage.RuntimeCredentialMetadata{}, claimFault("VALIDATION", "Renewal must extend the current credential expiry.")
			}
			if _, err := tx.Exec(ctx, `UPDATE mantis.agent_tokens SET expires_at=$3 WHERE tenant_id=$1 AND token_id=$2`,
				in.Tenant, current.id, expiry); err != nil {
				return storage.RuntimeCredentialMetadata{}, err
			}
			metadata := storage.RuntimeCredentialMetadata{Actor: target.actor, TokenID: current.id, Generation: current.generation, Expires: expiry}
			return metadata, writeCredentialEvent(ctx, tx, target, "agent_credential_renewed", "active")
		})
	})
}

// RevokeRuntimeAgent immediately invalidates every generation and disables the identity.
func (s *Schema) RevokeRuntimeAgent(ctx context.Context, tenant, token, agent string) error {
	return s.DeactivateRuntimeAgent(ctx, storage.RuntimeAgentDeactivation{Tenant: tenant, AgentID: agent, OwnerCredential: token})
}

func (s *Schema) DeactivateRuntimeAgent(ctx context.Context, cmd storage.RuntimeAgentDeactivation) error {
	return s.deactivateRuntimeAgentOn(ctx, s.pool, cmd)
}

func (s *Schema) deactivateRuntimeAgentOn(ctx context.Context, writer transactionStarter, cmd storage.RuntimeAgentDeactivation) error {
	in := storage.RuntimeCredentialChange{Tenant: cmd.Tenant, AgentID: cmd.AgentID, OwnerCredential: cmd.OwnerCredential}
	_, err := runKeyedCredentialCommand(ctx, s, writer, cmd.Tenant, cmd.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (struct{}, error) {
		target, err := lockCredentialTarget(ctx, tx, in)
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, cmd.Record(ctx, target.home, receipts, func() error {
			return deactivateRuntimeAgent(ctx, tx, target)
		})
	})
	return err
}

func deactivateRuntimeAgent(ctx context.Context, tx pgx.Tx, target credentialTarget) error {
	revoked, err := tx.Exec(ctx, `UPDATE mantis.agent_tokens SET revoked_at=$3
		WHERE tenant_id=$1 AND agent_id=$2 AND revoked_at IS NULL`, target.key.Tenant, target.actor.ID, target.at)
	if err != nil || (target.disabled && revoked.RowsAffected() == 0) {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE mantis.agents SET disabled_at=COALESCE(disabled_at,$3)
		WHERE tenant_id=$1 AND id=$2`, target.key.Tenant, target.actor.ID, target.at); err != nil {
		return err
	}
	return writeCredentialEvent(ctx, tx, target, "agent_revoked", "disabled")
}

// writeCredentialEvent keeps the audit in the same commit as the credential mutation.
func writeCredentialEvent(ctx context.Context, tx pgx.Tx, target credentialTarget, kind, state string) error {
	if target.key.Project == "" {
		return nil
	}
	_, err := appendTaskEvent(ctx, tx, target.key, "", target.actor.ID, kind, state, target.at)
	return err
}
