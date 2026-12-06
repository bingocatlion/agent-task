// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const pendingRuntimeAutomatic = `d.automatic AND (d.status IN ('submitting','unresolved','running') OR d.release_pending)`

func (s *Schema) AutomaticRunnerWork(ctx context.Context, tenant, platform, afterProject string) ([]storage.AutomaticRunnerWork, error) {
	rows, err := s.pool.Query(ctx, `SELECT p.project_id,p.agent_id,p.version,b.id,b.version,b.platform_project,b.workflow_id,b.runner_id
		FROM mantis.runner_auto_policies p JOIN mantis.runner_bindings b
		ON (p.tenant_id,p.project_id,p.binding_id,p.binding_version)=(b.tenant_id,b.project_id,b.id,b.version)
		WHERE p.tenant_id=$1 AND b.base_url=$2 AND p.project_id>$3 AND p.enabled AND b.enabled
		AND EXISTS(SELECT 1 FROM mantis.tasks t WHERE (t.tenant_id,t.project_id)=(p.tenant_id,p.project_id) AND t.status='todo' AND NOT t.human_only)
		AND NOT EXISTS(SELECT 1 FROM mantis.runner_dispatches d WHERE (d.tenant_id,d.project_id)=(p.tenant_id,p.project_id) AND `+pendingRuntimeAutomatic+`)
		AND EXISTS(SELECT 1 `+scheduledRunnerAgent+` AND (g.tenant_id,g.project_id,g.agent_id)=(p.tenant_id,p.project_id,p.agent_id))
		ORDER BY p.project_id LIMIT $4`, tenant, platform, afterProject, runnerOutboxPage)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.AutomaticRunnerWork, error) {
		job := storage.AutomaticRunnerWork{ProjectKey: storage.ProjectKey{Tenant: tenant}, Target: storage.DispatchBinding{BaseURL: platform, Enabled: true}}
		b := &job.Target
		err := row.Scan(&job.Project, &job.AgentID, &job.PolicyVersion, &b.ID, &b.Version, &b.PlatformProject, &b.WorkflowID, &b.RunnerID)
		b.Project = job.Project
		return job, err
	})
}

func (s *Schema) ReserveAutomaticRunnerDispatch(ctx context.Context, job storage.AutomaticRunnerWork) (storage.RunnerDispatchRef, error) {
	return s.reserveAutomaticRunnerDispatch(ctx, s.pool, job)
}

func (s *Schema) reserveAutomaticRunnerDispatch(ctx context.Context, writer transactionStarter, job storage.AutomaticRunnerWork) (storage.RunnerDispatchRef, error) {
	ref := storage.RunnerDispatchRef{ProjectKey: job.ProjectKey, RequestID: generateTaskToken("auto_")}
	var out *storage.Dispatch
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		out = nil
		var credential string
		err := tx.QueryRow(ctx, `SELECT c.token_hash `+scheduledRunnerAgent+`
			AND g.tenant_id=$1 AND g.project_id=$2 AND g.agent_id=$3 ORDER BY c.generation DESC,c.token_id LIMIT 1`,
			job.Tenant, job.Project, job.AgentID).Scan(&credential)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		authority := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
		agent, depsPolicy, now, err := lockAuthorizedTaskProject(authority, tx, job.ProjectKey, credential)
		if automaticRunnerAccessLost(err) {
			return nil
		}
		if err != nil || agent != job.AgentID {
			return err
		}
		allowed, err := runnerAutoPolicyCurrent(ctx, tx, job.ProjectKey, job.AgentID, job.PolicyVersion, job.Target)
		if err != nil || !allowed {
			return err
		}
		var pending bool
		err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.runner_dispatches d
			WHERE d.tenant_id=$1 AND d.project_id=$2 AND `+pendingRuntimeAutomatic+`)`, job.Tenant, job.Project).Scan(&pending)
		if err != nil || pending {
			return err
		}
		command := storage.TaskClaimCommand{ProjectKey: job.ProjectKey, Labels: []string{}}
		lease, err := selectClaim(ctx, tx, command, agent, depsPolicy, now)
		if err != nil || lease == nil {
			return err
		}
		out, err = createRunnerDispatch(ctx, tx, ref, *lease, job.Target, credentialDigest(ref.RequestID), credential, job.PolicyVersion)
		return err
	})
	if errors.Is(err, errUnknownTaskCommit) && ctx.Err() == nil {
		var confirmed bool
		readErr := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
			row, err := loadRunnerDispatch(ctx, tx, ref)
			if err != nil {
				return err
			}
			// The generated request and pinned inputs identify this reservation even after another worker advances it.
			confirmed = row.Automatic && row.agent == job.AgentID && row.autoPolicyVersion == job.PolicyVersion &&
				row.fingerprint == credentialDigest(ref.RequestID) && row.Target != nil && *row.Target == job.Target
			return nil
		})
		if readErr == nil && confirmed {
			return ref, nil
		}
	}
	if err != nil {
		return storage.RunnerDispatchRef{}, keyedCommandError(ref.RequestID, err)
	}
	if out == nil {
		return storage.RunnerDispatchRef{}, nil
	}
	return ref, nil
}

func automaticRunnerAccessLost(err error) bool {
	var known *storage.TaskClaimError
	return errors.As(err, &known) && (known.Code == "UNAUTHORIZED" || known.Code == "FORBIDDEN")
}

func runnerAutoPolicyCurrent(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, agent string, version int64, target storage.DispatchBinding) (bool, error) {
	var allowed bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.runner_auto_policies p JOIN mantis.runner_bindings b
		ON (p.tenant_id,p.project_id,p.binding_id,p.binding_version)=(b.tenant_id,b.project_id,b.id,b.version)
		JOIN mantis.project_grants g ON (p.tenant_id,p.project_id,p.agent_id)=(g.tenant_id,g.project_id,g.agent_id)
		WHERE p.tenant_id=$1 AND p.project_id=$2 AND p.agent_id=$3 AND p.version=$4 AND p.enabled AND b.enabled
		AND g.enabled AND NOT g.is_owner AND NOT g.reviewer AND g.scope IN ('write','admin')
		AND (b.id,b.version,b.base_url,b.platform_project,b.workflow_id,b.runner_id)=($5,$6,$7,$8,$9,$10))`,
		key.Tenant, key.Project, agent, version, target.ID, target.Version, target.BaseURL, target.PlatformProject, target.WorkflowID, target.RunnerID).Scan(&allowed)
	return allowed, err
}
