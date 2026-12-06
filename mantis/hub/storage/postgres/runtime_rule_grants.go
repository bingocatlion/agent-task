// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func authorizeRuntimeRuleGrant(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token, resource, target, action string) (storage.RuntimeActor, error) {
	actor, _, err := lookupRuntimeActor(ctx, tx, key.Tenant, token)
	if err != nil || actor.Owner {
		return actor, err
	}
	if key.Project == "" {
		key.Project = actor.Project
	}
	if key.Project != actor.Project {
		return actor, claimFault("FORBIDDEN", "Project access denied.")
	}
	var enabled bool
	err = tx.QueryRow(ctx, `SELECT g.enabled FROM mantis.rule_grants g JOIN mantis.agent_tokens t USING (tenant_id,token_id)
		WHERE g.tenant_id=$1 AND t.token_hash=$2 AND g.project_id=$3 AND g.resource=$4 AND g.resource_id=$5
			AND g.action=$6 AND g.channel=$7 AND g.enabled AND t.expires_at>clock_timestamp() FOR SHARE OF g`,
		key.Tenant, credentialDigest(token), key.Project, resource, target, action, storage.CredentialRequestChannel(ctx)).Scan(&enabled)
	if errors.Is(err, pgx.ErrNoRows) {
		err = claimFault("FORBIDDEN", "This identity lacks a rule grant for the requested object and channel.")
	}
	return actor, err
}

func (s *Schema) ReadRuntimeRuleGrantsForDiscovery(ctx context.Context, tenant, token string) (storage.RuntimeActor, bool, bool, error) {
	var actor storage.RuntimeActor
	var draft, override bool
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		actor, _, err = findRuntimeActor(ctx, tx, tenant, token, true)
		if err != nil {
			return err
		}
		if actor.Owner {
			draft, override = true, true
			return nil
		}
		return tx.QueryRow(ctx, `SELECT
			COALESCE(bool_or(resource='rule_set' AND action='edit_draft'),false),
			COALESCE(bool_or(resource='project_rules' AND resource_id=$3 AND action='edit_override'),false)
			FROM mantis.rule_grants g JOIN mantis.agent_tokens t USING (tenant_id,token_id)
			WHERE g.tenant_id=$1 AND t.token_hash=$2 AND g.project_id=$3 AND g.channel='mcp' AND g.enabled`,
			tenant, credentialDigest(token), actor.Project).Scan(&draft, &override)
	})
	return actor, draft, override, err
}

const ruleGrantReceiptLockNamespace = 0x4d524752

func (s *Schema) WriteRuntimeRuleGrant(ctx context.Context, tenant, token string, in storage.RuleGrantInput) (storage.RuleGrant, error) {
	return s.writeRuntimeRuleGrantOn(ctx, s.pool, tenant, token, in)
}

func (s *Schema) writeRuntimeRuleGrantOn(ctx context.Context, writer transactionStarter, tenant, token string, in storage.RuleGrantInput) (storage.RuleGrant, error) {
	wanted := storage.RuleGrant{RuleGrantActor: in.RuleGrantActor, Resource: in.Resource, ResourceID: in.ResourceID, Action: in.Action, Channel: in.Channel}
	if in.Enabled == nil || in.ExpectedVersion == nil {
		return wanted, claimFault("VALIDATION", "Supply enabled and expected grant version.")
	}
	wanted.Enabled = *in.Enabled
	return runKeyedReceiptCommand(ctx, s, writer, tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.RuleGrant, error) {
		if in.RequestID != "" {
			if _, err := requireRuntimeOwner(ctx, tx, tenant, token); err != nil {
				return storage.RuleGrant{}, err
			}
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2 || chr(31) || $3 || chr(31) || $4))`,
				ruleGrantReceiptLockNamespace, tenant, in.Project, in.RequestID); err != nil {
				return storage.RuleGrant{}, err
			}
		}
		return in.Record(ctx, receipts, func() (storage.RuleGrant, error) {
			result := wanted
			request := storage.RuntimeCredentialChange{Tenant: tenant, OwnerCredential: token, AgentID: in.AgentID, Project: in.Project}
			target, err := lockCredentialTarget(ctx, tx, request)
			if err != nil {
				return storage.RuleGrant{}, err
			}
			if target.home != in.Project {
				return storage.RuleGrant{}, claimFault("NOT_FOUND", "Agent not found in the grant project.")
			}
			current, err := latestRuntimeToken(ctx, tx, request)
			if err != nil {
				return storage.RuleGrant{}, err
			}
			if result.Enabled && (target.disabled || target.actor.Scope == "" || current.revoked || !current.expires.After(target.at)) {
				return storage.RuleGrant{}, claimFault("CONFLICT", "Only an active credential can receive a rule grant.")
			}
			if in.Resource == storage.RuleSetResource {
				var exists bool
				err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.rule_sets WHERE tenant_id=$1 AND slug=$2)`, tenant, in.ResourceID).Scan(&exists)
				if err != nil {
					return storage.RuleGrant{}, err
				}
				if !exists {
					return storage.RuleGrant{}, claimFault("NOT_FOUND", "Rule set not found.")
				}
			}
			if err := saveRuntimeRuleGrant(ctx, tx, tenant, current.id, in, &result); err != nil {
				return storage.RuleGrant{}, err
			}
			detail := fmt.Sprintf("%s/%s/%s/%s/%t", in.AgentID, in.ResourceID, in.Action, in.Channel, result.Enabled)
			_, err = appendTaskEvent(ctx, tx, target.key, "", target.ownerID, "rule.grant_changed", detail, target.at)
			return result, err
		})
	})
}

func saveRuntimeRuleGrant(ctx context.Context, tx pgx.Tx, tenant, tokenID string, in storage.RuleGrantInput, out *storage.RuleGrant) error {
	args := []any{tenant, tokenID, in.Project, in.Resource, in.ResourceID, in.Action, in.Channel, out.Enabled}
	query := `INSERT INTO mantis.rule_grants(tenant_id,token_id,project_id,resource,resource_id,action,channel,enabled,version)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,1) ON CONFLICT DO NOTHING RETURNING version`
	if *in.ExpectedVersion != 0 {
		query = `UPDATE mantis.rule_grants SET enabled=$8,version=version+1
			WHERE tenant_id=$1 AND token_id=$2 AND project_id=$3 AND resource=$4 AND resource_id=$5 AND action=$6 AND channel=$7 AND version=$9
			RETURNING version`
		args = append(args, *in.ExpectedVersion)
	}
	err := tx.QueryRow(ctx, query, args...).Scan(&out.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return claimFault("VERSION_CONFLICT", "Rule grant changed. Read its current version before editing.")
	}
	return err
}

func (s *Schema) ListRuntimeRuleGrants(ctx context.Context, tenant, token string, in storage.RuleGrantActor) ([]storage.RuleGrant, error) {
	var out []storage.RuleGrant
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := requireRuntimeOwner(ctx, tx, tenant, token); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT resource,resource_id,action,g.channel,enabled,version
			FROM mantis.rule_grants g JOIN mantis.agent_tokens t USING (tenant_id,token_id)
			WHERE g.tenant_id=$1 AND g.project_id=$2 AND t.agent_id=$3 AND g.token_id=(
				SELECT token_id FROM mantis.agent_tokens WHERE tenant_id=$1 AND agent_id=$3 AND NOT independent ORDER BY generation DESC LIMIT 1
			) ORDER BY resource,resource_id,action,g.channel`, tenant, in.Project, in.AgentID)
		if err != nil {
			return err
		}
		defer rows.Close()
		out = []storage.RuleGrant{}
		for rows.Next() {
			item := storage.RuleGrant{RuleGrantActor: in}
			if err := rows.Scan(&item.Resource, &item.ResourceID, &item.Action, &item.Channel, &item.Enabled, &item.Version); err != nil {
				return err
			}
			out = append(out, item)
		}
		return rows.Err()
	})
	return out, err
}
