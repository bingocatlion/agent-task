// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) ListRuntimeProjectGrants(ctx context.Context, in storage.RuntimeCredentialChange) ([]storage.AgentProjectGrant, error) {
	items := []storage.AgentProjectGrant{}
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		owner, err := requireRuntimeOwner(ctx, tx, in.Tenant, in.OwnerCredential)
		if err != nil {
			return err
		}
		if owner.ID == in.AgentID {
			return claimFault("FORBIDDEN", "The runtime Owner is managed by the service configuration.")
		}
		var exists bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM mantis.agents WHERE tenant_id=$1 AND id=$2)",
			in.Tenant, in.AgentID).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return claimFault("NOT_FOUND", "Agent not found.")
		}
		rows, err := tx.Query(ctx, `SELECT g.project_id,g.scope,g.reviewer,g.enabled,COALESCE(a.home_project=g.project_id,false),g.version
			FROM mantis.project_grants g JOIN mantis.agents a ON (a.tenant_id,a.id)=(g.tenant_id,g.agent_id)
			WHERE g.tenant_id=$1 AND g.agent_id=$2 AND NOT g.is_owner ORDER BY g.project_id`, in.Tenant, in.AgentID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var item storage.AgentProjectGrant
			if err := rows.Scan(&item.Project, &item.Scope, &item.Reviewer, &item.Enabled, &item.Primary, &item.Version); err != nil {
				return err
			}
			items = append(items, item)
		}
		return rows.Err()
	})
	return items, err
}

func (s *Schema) PutRuntimeProjectGrant(ctx context.Context, in storage.RuntimeCredentialChange, input storage.AgentProjectGrant, expected int64) (storage.AgentProjectGrant, error) {
	return s.putRuntimeProjectGrantOn(ctx, s.pool, in, input, expected)
}

func (s *Schema) putRuntimeProjectGrantOn(ctx context.Context, writer transactionStarter, in storage.RuntimeCredentialChange, input storage.AgentProjectGrant, expected int64) (storage.AgentProjectGrant, error) {
	input.Project = in.Project
	cmd := storage.ProjectGrantCommand{AgentID: in.AgentID, Grant: input, ExpectedVersion: expected, RequestID: in.RequestID}
	return runKeyedCredentialCommand(ctx, s, writer, in.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.AgentProjectGrant, error) {
		target, err := lockCredentialTarget(ctx, tx, in)
		if err != nil {
			return storage.AgentProjectGrant{}, err
		}
		return cmd.Record(ctx, receipts, func() (storage.AgentProjectGrant, error) {
			return changeProjectGrant(ctx, tx, target, in, input, expected)
		})
	})
}

func changeProjectGrant(ctx context.Context, tx pgx.Tx, target credentialTarget, in storage.RuntimeCredentialChange,
	input storage.AgentProjectGrant, expected int64) (storage.AgentProjectGrant, error) {
	current := storage.AgentProjectGrant{Project: in.Project, Primary: in.Project == target.home}
	err := tx.QueryRow(ctx, `SELECT scope,reviewer,enabled,version FROM mantis.project_grants
		WHERE tenant_id=$1 AND agent_id=$2 AND project_id=$3 AND NOT is_owner`, in.Tenant, in.AgentID, in.Project).
		Scan(&current.Scope, &current.Reviewer, &current.Enabled, &current.Version)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return storage.AgentProjectGrant{}, err
	}
	if current.Version != expected {
		return storage.AgentProjectGrant{}, claimFault("CONFLICT", "The project grant changed. Reload it before updating.")
	}
	if current.Primary && !input.Enabled {
		return storage.AgentProjectGrant{}, claimFault("CONFLICT", "Use Agent deactivation to revoke the primary project.")
	}
	if !input.Enabled && current.Version == 0 {
		return storage.AgentProjectGrant{}, claimFault("NOT_FOUND", "Project grant not found.")
	}
	if !input.Enabled {
		input.Scope, input.Reviewer = current.Scope, current.Reviewer
	}
	if current.Version != 0 && current.Enabled == input.Enabled && current.Scope == input.Scope && current.Reviewer == input.Reviewer {
		return current, nil
	}
	out := storage.AgentProjectGrant{Project: current.Project, Scope: input.Scope, Reviewer: input.Reviewer,
		Enabled: input.Enabled, Primary: current.Primary, Version: current.Version + 1}
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.project_grants(tenant_id,project_id,agent_id,scope,reviewer,enabled,version)
		VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (tenant_id,project_id,agent_id) DO UPDATE SET
		scope=EXCLUDED.scope,reviewer=EXCLUDED.reviewer,enabled=EXCLUDED.enabled,version=EXCLUDED.version`,
		in.Tenant, in.Project, in.AgentID, out.Scope, out.Reviewer, out.Enabled, out.Version); err != nil {
		return storage.AgentProjectGrant{}, err
	}
	if target.home == "" {
		if err := tx.QueryRow(ctx, `SELECT COALESCE(home_project=$3,false) FROM mantis.agents WHERE tenant_id=$1 AND id=$2`,
			in.Tenant, in.AgentID, in.Project).Scan(&out.Primary); err != nil {
			return storage.AgentProjectGrant{}, err
		}
	}
	kind, status := "agent_project_grant_updated", "active"
	if !out.Enabled {
		kind, status = "agent_project_grant_revoked", "disabled"
		if _, err := tx.Exec(ctx, `UPDATE mantis.agent_tokens SET revoked_at=$4
			WHERE tenant_id=$1 AND agent_id=$2 AND project_id=$3 AND revoked_at IS NULL`,
			in.Tenant, in.AgentID, in.Project, target.at); err != nil {
			return storage.AgentProjectGrant{}, err
		}
	}
	if !out.Enabled || (current.Version > 0 && !current.Enabled) {
		// An imported grant can retain ref entries from a store that only revoked project access.
		if _, err := tx.Exec(ctx, `WITH removed AS (
			DELETE FROM mantis.repository_ref_grants WHERE tenant_id=$1 AND project_id=$2 AND agent_id=$3
			RETURNING repository_id
		) UPDATE mantis.repository_ref_policies SET version=version+1
			WHERE tenant_id=$1 AND project_id=$2 AND repository_id IN (SELECT repository_id FROM removed)`,
			in.Tenant, in.Project, in.AgentID); err != nil {
			return storage.AgentProjectGrant{}, err
		}
	}
	if !out.Enabled || out.Reviewer || out.Scope == "read" {
		if _, err := tx.Exec(ctx, `UPDATE mantis.runner_auto_policies SET enabled=false,version=version+1
			WHERE tenant_id=$1 AND project_id=$2 AND agent_id=$3 AND enabled`, in.Tenant, in.Project, in.AgentID); err != nil {
			return storage.AgentProjectGrant{}, err
		}
	}
	return out, writeCredentialEvent(ctx, tx, target, kind, status)
}
