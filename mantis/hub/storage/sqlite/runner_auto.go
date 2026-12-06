// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
)

const pendingAutomaticDispatch = `d.automatic=1 AND (d.status IN ('submitting','unresolved','running') OR d.release_pending=1)`

func AutomaticRunnerDispatchPending(ctx context.Context, tx *sql.Tx, project string) (bool, error) {
	var pending bool
	err := tx.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM dispatches d WHERE d.project=? AND "+pendingAutomaticDispatch+")",
		project).Scan(&pending)
	return pending, err
}

type AutomaticRunnerCandidate struct {
	Actor          storage.RuntimeActor
	Target         storage.DispatchBinding
	RequestID      string
	PolicyVersion  int64
	CredentialHash string `json:"-"`
}

// ListAutomaticRunnerCandidates reads current policies or an existing keyed reservation to recover.
func ListAutomaticRunnerCandidates(ctx context.Context, db *sql.DB, now int64) ([]AutomaticRunnerCandidate, error) {
	rows, err := db.QueryContext(ctx, `SELECT p.project,b.id,b.base_url,b.platform_project,b.workflow_id,b.runner_id,b.enabled,b.version,
		a.id,a.name,c.scope,c.token_hash,p.version,COALESCE(d.request_id,''),COALESCE(d.target_snapshot,'')
		FROM auto_dispatch_policies p JOIN dispatch_bindings b ON b.id=p.binding_id
		LEFT JOIN dispatches d ON d.project=p.project AND `+pendingAutomaticDispatch+`
		JOIN agents a ON a.id=COALESCE(d.agent_id,p.agent_id)
		JOIN agent_credential_access c ON c.token_id=(SELECT candidate.token_id FROM agent_credential_access candidate
			WHERE candidate.agent_id=a.id AND candidate.project=p.project AND candidate.expires>?
			AND candidate.scope IN ('write','admin') AND candidate.reviewer=0 AND candidate.channel IN ('both','rest') AND candidate.permission_policy=''
			AND (d.request_id IS NULL OR candidate.token_hash=COALESCE(d.credential_hash,a.token_hash))
			ORDER BY candidate.generation DESC LIMIT 1)
		WHERE ((d.request_id IS NOT NULL AND d.cancel_requested=0 AND d.release_pending=0) OR
			(d.request_id IS NULL AND p.enabled=1 AND b.enabled=1 AND b.version=p.binding_version
			 AND EXISTS (SELECT 1 FROM tasks t WHERE t.project=p.project AND t.status='todo')))
		ORDER BY p.project`, now)
	if err != nil {
		return nil, err
	}
	var out []AutomaticRunnerCandidate
	for rows.Next() {
		var item AutomaticRunnerCandidate
		var snapshot string
		b, a := &item.Target, &item.Actor
		if err := rows.Scan(&a.Project, &b.ID, &b.BaseURL, &b.PlatformProject, &b.WorkflowID, &b.RunnerID, &b.Enabled, &b.Version,
			&a.ID, &a.Name, &a.Scope, &item.CredentialHash, &item.PolicyVersion, &item.RequestID, &snapshot); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		b.Project = a.Project
		if item.RequestID != "" {
			if err := json.Unmarshal([]byte(snapshot), b); err != nil {
				return nil, errors.Join(err, rows.Close())
			}
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

type rowReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func AutomaticRunnerPermitted(ctx context.Context, db rowReader, agent, digest string, target storage.DispatchBinding, policyVersion, now int64) (bool, error) {
	var allowed bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM auto_dispatch_policies p JOIN dispatch_bindings b ON b.id=p.binding_id
		JOIN agent_credential_access c ON c.agent_id=p.agent_id AND c.project=p.project
		WHERE p.project=? AND p.enabled=1 AND (?=0 OR p.version=?) AND b.enabled=1 AND b.version=p.binding_version AND b.id=? AND b.version=?
		AND c.agent_id=? AND c.token_hash=? AND c.expires>? AND c.scope IN ('write','admin')
		AND c.reviewer=0 AND c.channel IN ('both','rest') AND c.permission_policy='')`,
		target.Project, policyVersion, policyVersion, target.ID, target.Version, agent, digest, now).Scan(&allowed)
	return allowed, err
}

func ReadAutomaticRunnerPolicy(ctx context.Context, tx *sql.Tx, project string) (storage.AutoDispatchPolicy, error) {
	policy := storage.AutoDispatchPolicy{Project: project}
	err := tx.QueryRowContext(ctx, "SELECT binding_id,binding_version,agent_id,enabled FROM auto_dispatch_policies WHERE project=?", project).
		Scan(&policy.BindingID, &policy.BindingVersion, &policy.AgentID, &policy.Enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return policy, nil
	}
	return policy, err
}

func DisableAutomaticRunnerPolicy(ctx context.Context, tx *sql.Tx, project string) error {
	_, err := tx.ExecContext(ctx, "UPDATE auto_dispatch_policies SET enabled=0,version=version+1 WHERE project=?", project)
	return err
}

func ReadEligibleAutomaticBindingVersion(ctx context.Context, tx *sql.Tx, policy storage.AutoDispatchPolicy, now int64) (int, error) {
	var version int
	err := tx.QueryRowContext(ctx, `SELECT b.version FROM dispatch_bindings b
		WHERE b.id=? AND b.project=? AND b.enabled=1 AND EXISTS (SELECT 1 FROM agent_credential_access c
		WHERE c.project=b.project AND c.agent_id=? AND c.scope IN ('write','admin') AND c.expires>?
		AND c.reviewer=0 AND c.channel IN ('both','rest') AND c.permission_policy='')`,
		policy.BindingID, policy.Project, policy.AgentID, now).Scan(&version)
	return version, err
}

func EnableAutomaticRunnerPolicy(ctx context.Context, tx *sql.Tx, in storage.AutoDispatchPolicy) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO auto_dispatch_policies(project,binding_id,binding_version,agent_id,enabled) VALUES(?,?,?,?,1)
		ON CONFLICT(project) DO UPDATE SET binding_id=excluded.binding_id,binding_version=excluded.binding_version,agent_id=excluded.agent_id,enabled=1,
		version=auto_dispatch_policies.version+1`, in.Project, in.BindingID, in.BindingVersion, in.AgentID)
	return err
}
