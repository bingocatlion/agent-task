// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const scheduledRunnerAgent = `FROM mantis.project_grants g
	JOIN mantis.agents a ON (a.tenant_id,a.id)=(g.tenant_id,g.agent_id)
	JOIN mantis.agent_tokens c ON (c.tenant_id,c.agent_id)=(a.tenant_id,a.id)` + managedConsoleCredentialReadJoins + `
	WHERE g.enabled AND NOT g.is_owner AND NOT g.reviewer AND g.scope IN ('write','admin')
	AND COALESCE(c.project_id,a.home_project)=g.project_id AND c.channel IN ('both','rest') AND c.permission_policy=''
	AND a.disabled_at IS NULL AND c.revoked_at IS NULL AND ` + managedConsoleSubjectDeadlineSQL + `>clock_timestamp()`

func (s *Schema) ReadRunnerAutoPolicy(ctx context.Context, key storage.ProjectKey, credential string) (storage.AutoDispatchPolicy, error) {
	var out storage.AutoDispatchPolicy
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, _, err := runtimeProjectReader(ctx, tx, key, credential)
		if err != nil {
			return err
		}
		if !actor.Owner {
			return claimFault("FORBIDDEN", "Owner permission is required.")
		}
		out, err = readRunnerAutoPolicy(ctx, tx, key)
		return err
	})
	return out, err
}

func readRunnerAutoPolicy(ctx context.Context, tx pgx.Tx, key storage.ProjectKey) (storage.AutoDispatchPolicy, error) {
	out := storage.AutoDispatchPolicy{Project: key.Project}
	err := tx.QueryRow(ctx, `SELECT binding_id,binding_version,agent_id,enabled FROM mantis.runner_auto_policies
		WHERE tenant_id=$1 AND project_id=$2`, key.Tenant, key.Project).
		Scan(&out.BindingID, &out.BindingVersion, &out.AgentID, &out.Enabled)
	if errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	return out, err
}

func (s *Schema) PutRunnerAutoPolicy(ctx context.Context, key storage.ProjectKey, credential string, input storage.AutoDispatchPolicy) (storage.AutoDispatchPolicy, error) {
	return s.putRunnerAutoPolicyOn(ctx, s.pool, key, credential, input)
}

func (s *Schema) putRunnerAutoPolicyOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, credential string, input storage.AutoDispatchPolicy) (storage.AutoDispatchPolicy, error) {
	if input.RequestID != "" && ((input.Project != "" && input.Project != key.Project) || input.BindingVersion != 0) {
		return storage.AutoDispatchPolicy{}, claimFault("VALIDATION", "Supply the project and omit the assigned Runner binding version.")
	}
	input.Project = key.Project
	var out storage.AutoDispatchPolicy
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		owner, now, err := lockReviewActor(ctx, tx, key, credential, true)
		if err != nil {
			return err
		}
		out, err = input.Record(ctx, commandReceipts{tx, key.Tenant}, func(input storage.AutoDispatchPolicy) (storage.AutoDispatchPolicy, error) {
			kind := "dispatch_auto_enabled"
			if input.Enabled {
				if err := enableRunnerAutoPolicy(ctx, tx, key, input); err != nil {
					return storage.AutoDispatchPolicy{}, err
				}
			} else {
				kind = "dispatch_auto_disabled"
				changed, err := tx.Exec(ctx, `UPDATE mantis.runner_auto_policies SET enabled=false,version=version+1
					WHERE tenant_id=$1 AND project_id=$2 AND enabled`, key.Tenant, key.Project)
				if err != nil {
					return storage.AutoDispatchPolicy{}, err
				}
				if changed.RowsAffected() == 0 {
					return readRunnerAutoPolicy(ctx, tx, key)
				}
			}
			if _, err := appendTaskEvent(ctx, tx, key, "", owner.id, kind, "", now); err != nil {
				return storage.AutoDispatchPolicy{}, err
			}
			return readRunnerAutoPolicy(ctx, tx, key)
		})
		return err
	})
	return recoverProjectOwnerCommand(ctx, s, key, credential, input.RequestID, out, err, func(tx pgx.Tx) (storage.AutoDispatchPolicy, error) {
		return input.Record(ctx, commandReceipts{tx, key.Tenant}, func(storage.AutoDispatchPolicy) (storage.AutoDispatchPolicy, error) {
			return storage.AutoDispatchPolicy{}, errUnknownTaskCommit
		})
	})
}

func enableRunnerAutoPolicy(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, input storage.AutoDispatchPolicy) error {
	changed, err := tx.Exec(ctx, `INSERT INTO mantis.runner_auto_policies AS p
		(tenant_id,project_id,binding_id,binding_version,agent_id,enabled,version)
		SELECT b.tenant_id,b.project_id,b.id,b.version,$4,true,1 FROM mantis.runner_bindings b
		WHERE b.tenant_id=$1 AND b.project_id=$2 AND b.id=$3 AND b.enabled
		AND EXISTS(SELECT 1 `+scheduledRunnerAgent+` AND g.tenant_id=b.tenant_id AND g.project_id=b.project_id AND g.agent_id=$4)
		ON CONFLICT (tenant_id,project_id) DO UPDATE SET binding_id=excluded.binding_id,binding_version=excluded.binding_version,
		agent_id=excluded.agent_id,enabled=true,version=p.version+1`, key.Tenant, key.Project, input.BindingID, input.AgentID)
	if err == nil && changed.RowsAffected() == 0 {
		return claimFault("FORBIDDEN", "An enabled binding and an active write Agent in this project are required.")
	}
	return err
}
