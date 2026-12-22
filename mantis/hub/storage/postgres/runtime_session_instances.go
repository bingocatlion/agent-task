// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) RegisterRuntimeSession(ctx context.Context, in storage.RuntimeAgentCreation, session storage.RuntimeSessionRegistration) (storage.RuntimeIssuedCredential, error) {
	in.Session = &session
	return s.CreateRuntimeAgentWithReceipt(ctx, in)
}

func validateRuntimeSessionRegistration(in storage.RuntimeAgentCreation, session storage.RuntimeSessionRegistration) error {
	if !identifier.MatchString(in.RequestID) || !identifier.MatchString(session.OwnerUserID) || !identifier.MatchString(session.SessionID) ||
		(session.Source != "console" && session.Source != "platform") || !storage.ValidTaskText(session.DefinitionID) ||
		len(session.DefinitionID) > 128 || in.Scope != "write" || in.Reviewer {
		return claimFault("VALIDATION", "Supply a valid trusted account and writable session registration.")
	}
	return nil
}

func insertRuntimeSession(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, agent, owner string, session storage.RuntimeSessionRegistration, now time.Time) error {
	_, err := tx.Exec(ctx, `INSERT INTO mantis.session_instances
		(tenant_id,project_id,agent_id,owner_user_id,session_id,parent_agent_id,registered_by,source,definition_id,started_at)
		VALUES ($1,$2,$3,$4,$5,(SELECT agent_id FROM mantis.session_instances WHERE
			(tenant_id,project_id,owner_user_id,session_id)=($1,$2,$4,$5) AND parent_agent_id IS NULL),$6,$7,$8,$9)`,
		key.Tenant, key.Project, agent, session.OwnerUserID, session.SessionID, owner, session.Source, session.DefinitionID, now)
	return err
}

func runtimeSessionMatches(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, agent string, session storage.RuntimeSessionRegistration) (bool, error) {
	var active bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM mantis.session_instances WHERE
		(tenant_id,project_id,agent_id,owner_user_id,session_id,source,definition_id)=($1,$2,$3,$4,$5,$6,$7) AND exited_at IS NULL)`,
		key.Tenant, key.Project, agent, session.OwnerUserID, session.SessionID, session.Source, session.DefinitionID).Scan(&active)
	return active, err
}

func (s *Schema) ReportRuntimeSession(ctx context.Context, key storage.ProjectKey, credential string, exit bool) error {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	in := runtimeTaskWrite{TaskAccess: storage.TaskAccess{ProjectKey: key, Credential: credential}}
	return taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, expires, err := in.authorize(ctx, tx)
		if err != nil {
			return err
		}
		if actor.Owner {
			return claimFault("FORBIDDEN", "Only the registered session may report its lifecycle.")
		}
		_, now, err := lockTaskProject(ctx, tx, key)
		if err != nil {
			return err
		}
		if !expires.After(now) {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		var sessionID string
		err = tx.QueryRow(ctx, `SELECT i.session_id FROM mantis.session_instances i JOIN mantis.agent_tokens c
			ON (c.tenant_id,c.agent_id)=(i.tenant_id,i.agent_id)
			WHERE (i.tenant_id,i.project_id,i.agent_id)=($1,$2,$3) AND i.exited_at IS NULL
				AND c.token_hash=$4 AND NOT c.independent
				AND NOT EXISTS(SELECT 1 FROM mantis.agent_tokens newer
					WHERE (newer.tenant_id,newer.agent_id)=(c.tenant_id,c.agent_id)
					AND NOT newer.independent AND newer.generation>c.generation)`,
			key.Tenant, key.Project, actor.ID, credentialDigest(credential)).Scan(&sessionID)
		if errors.Is(err, pgx.ErrNoRows) {
			return claimFault("FORBIDDEN", "Only the registered session may report its lifecycle.")
		}
		if err != nil {
			return err
		}
		kind, state := "instance_heartbeat", "online"
		if exit {
			if _, err := tx.Exec(ctx, `UPDATE mantis.session_instances SET exited_at=$4
				WHERE (tenant_id,project_id,agent_id)=($1,$2,$3) AND exited_at IS NULL`, key.Tenant, key.Project, actor.ID, now); err != nil {
				return err
			}
			if err := deactivateRuntimeAgent(ctx, tx, credentialTarget{actor: actor, key: key, at: now}); err != nil {
				return err
			}
			kind, state = "instance_exited", "exited"
		} else if err := updateAgentPresence(ctx, tx, key.Tenant, actor.ID, "", "", now); err != nil {
			return err
		}
		_, err = appendTaskEvent(ctx, tx, key, "", actor.ID, kind, state, now)
		return err
	})
}
