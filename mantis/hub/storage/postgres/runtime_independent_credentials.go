// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

// IssueRuntimeCredential creates a token and its optional encrypted receipt in one transaction.
func (s *Schema) IssueRuntimeCredential(ctx context.Context, in storage.RuntimeCredentialChange) (storage.RuntimeIssuedCredential, error) {
	return s.issueRuntimeCredentialOn(ctx, s.pool, in)
}

func (s *Schema) issueRuntimeCredentialOn(ctx context.Context, writer transactionStarter, in storage.RuntimeCredentialChange) (storage.RuntimeIssuedCredential, error) {
	if in.RequestID != "" && !identifier.MatchString(in.RequestID) {
		return storage.RuntimeIssuedCredential{}, claimFault("VALIDATION", "Supply a valid request ID.")
	}
	result, err := runKeyedCredentialCommand(ctx, s, writer, in.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.RuntimeIssuedCredential, error) {
		target, err := lockCredentialTarget(ctx, tx, in)
		if err != nil {
			return storage.RuntimeIssuedCredential{}, err
		}
		if target.disabled {
			return storage.RuntimeIssuedCredential{}, claimFault("CONFLICT", "Reactivate this Agent before issuing another credential.")
		}
		if target.actor.Scope == "" {
			return storage.RuntimeIssuedCredential{}, claimFault("FORBIDDEN", "An enabled project grant is required before issuing this credential.")
		}
		return in.RecordIssuance(ctx, target.home, target.key.Project, receipts, storage.CredentialRotationKey(in.OwnerCredential),
			func(prior storage.RuntimeIssuedCredential) (bool, error) {
				var active bool
				err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM mantis.agent_tokens
					WHERE tenant_id=$1 AND agent_id=$2 AND token_id=$3 AND token_hash=$4 AND generation=$5 AND project_id=$6
					AND independent AND revoked_at IS NULL AND expires_at>$7)`, in.Tenant, in.AgentID, prior.TokenID,
					credentialDigest(prior.Token), prior.Generation, target.key.Project, target.at).Scan(&active)
				return active, err
			}, func() (storage.RuntimeIssuedCredential, error) {
				return issueRuntimeCredential(ctx, tx, in, target)
			})
	})
	var conflicting *pgconn.PgError
	// Agents in the same home project can issue into different projects and
	// race for the same Owner request ID without sharing a target project lock.
	if errors.As(err, &conflicting) && conflicting.Code == "23505" && conflicting.ConstraintName == "command_receipts_pkey" {
		return storage.RuntimeIssuedCredential{}, claimFault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	return result, err
}

// issueRuntimeCredential records an independent token and its project audit event.
func issueRuntimeCredential(ctx context.Context, tx pgx.Tx, in storage.RuntimeCredentialChange, target credentialTarget) (storage.RuntimeIssuedCredential, error) {
	generation, err := nextRuntimeTokenGeneration(ctx, tx, in)
	if err != nil {
		return storage.RuntimeIssuedCredential{}, err
	}
	result := storage.RuntimeIssuedCredential{RuntimeCredentialMetadata: storage.RuntimeCredentialMetadata{
		Actor: target.actor, TokenID: generateTaskToken("token_"), Generation: generation, Expires: target.at.Add(in.Lifetime),
	}, Token: in.NewCredential}
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.agent_tokens(tenant_id,token_id,agent_id,token_hash,generation,expires_at,independent,label,channel,project_id,permission_policy)
		VALUES($1,$2,$3,$4,$5,$6,true,$7,$8,$9,$10)`, in.Tenant, result.TokenID, in.AgentID, credentialDigest(in.NewCredential),
		generation, result.Expires, in.Label, in.Channel, target.key.Project, in.PermissionPolicy); err != nil {
		return storage.RuntimeIssuedCredential{}, err
	}
	return result, writeCredentialEvent(ctx, tx, target, "agent_credential_issued", "active")
}

func (s *Schema) ListRuntimeCredentials(ctx context.Context, in storage.RuntimeCredentialChange, before int64) ([]storage.AgentCredentialRecord, error) {
	items := []storage.AgentCredentialRecord{}
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		owner, err := requireRuntimeOwner(ctx, tx, in.Tenant, in.OwnerCredential)
		if err != nil {
			return err
		}
		if owner.ID == in.AgentID {
			return claimFault("FORBIDDEN", "The runtime Owner is managed by the service configuration.")
		}
		var now time.Time
		err = tx.QueryRow(ctx, "SELECT clock_timestamp() FROM mantis.agents WHERE tenant_id=$1 AND id=$2",
			in.Tenant, in.AgentID).Scan(&now)
		if errors.Is(err, pgx.ErrNoRows) {
			return claimFault("NOT_FOUND", "Agent not found.")
		}
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT t.token_id,t.generation,t.label,t.channel,t.independent,t.expires_at,t.revoked_at,u.last_used_at,
			COALESCE(t.project_id,a.home_project,''),t.permission_policy FROM mantis.agent_tokens t
			JOIN mantis.agents a ON (a.tenant_id,a.id)=(t.tenant_id,t.agent_id)
			LEFT JOIN mantis.agent_token_activity u ON (u.tenant_id,u.token_id)=(t.tenant_id,t.token_id)
			WHERE t.tenant_id=$1 AND t.agent_id=$2 AND ($3::bigint=0 OR t.generation<$3) ORDER BY t.generation DESC LIMIT $4`,
			in.Tenant, in.AgentID, before, storage.AgentCredentialPageSize+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var item storage.AgentCredentialRecord
			var policy string
			if err := rows.Scan(&item.TokenID, &item.Generation, &item.Label, &item.Channel, &item.Independent,
				&item.Expires, &item.Revoked, &item.LastUsed, &item.Project, &policy); err != nil {
				return err
			}
			if item.Permissions, err = storage.CredentialPermissions(policy); err != nil {
				return err
			}
			item.SetState(now)
			items = append(items, item)
		}
		return rows.Err()
	})
	return items, err
}

func (s *Schema) RevokeRuntimeCredential(ctx context.Context, in storage.RuntimeCredentialChange) error {
	return s.revokeRuntimeCredentialOn(ctx, s.pool, in)
}

func (s *Schema) revokeRuntimeCredentialOn(ctx context.Context, writer transactionStarter, in storage.RuntimeCredentialChange) error {
	if in.RequestID != "" && !identifier.MatchString(in.RequestID) {
		return claimFault("VALIDATION", "Supply a valid request ID.")
	}
	_, err := runKeyedCredentialCommand(ctx, s, writer, in.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (struct{}, error) {
		target, err := lockCredentialTarget(ctx, tx, in)
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, in.RecordRevocation(ctx, target.home, receipts, func() error {
			return revokeRuntimeCredential(ctx, tx, in, target)
		})
	})
	var conflicting *pgconn.PgError
	if errors.As(err, &conflicting) && conflicting.Code == "23505" && conflicting.ConstraintName == "command_receipts_pkey" {
		return claimFault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	return err
}

func revokeRuntimeCredential(ctx context.Context, tx pgx.Tx, in storage.RuntimeCredentialChange, target credentialTarget) error {
	updated, err := tx.Exec(ctx, `UPDATE mantis.agent_tokens SET revoked_at=$4
			WHERE tenant_id=$1 AND agent_id=$2 AND token_id=$3 AND revoked_at IS NULL`, in.Tenant, in.AgentID, in.TokenID, target.at)
	if err != nil {
		return err
	}
	if updated.RowsAffected() != 0 {
		return writeCredentialEvent(ctx, tx, target, "agent_credential_revoked", "disabled")
	}
	var exists bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.agent_tokens WHERE tenant_id=$1 AND agent_id=$2 AND token_id=$3)`,
		in.Tenant, in.AgentID, in.TokenID).Scan(&exists)
	if err == nil && !exists {
		return claimFault("NOT_FOUND", "Credential not found for this Agent.")
	}
	return err
}
