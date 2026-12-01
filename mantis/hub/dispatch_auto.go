// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

// AutoDispatchPolicy grants the managed server use of an exact binding version
// under an existing project Agent's identity. Projects are manual by default.
type AutoDispatchPolicy struct {
	Project        string `json:"project"`
	BindingID      string `json:"binding_id,omitempty"`
	BindingVersion int    `json:"binding_version,omitempty"`
	AgentID        string `json:"agent_id,omitempty"`
	Enabled        bool   `json:"enabled"`
}

// AutomaticDispatchWork is local to the managed dispatcher. The Agent's
// credential hash is never serialized or accepted via the policy API.
type AutomaticDispatchWork struct {
	Actor    Actor
	Target   DispatchBinding
	Input    DispatchInput
	Recovery bool
}

const pendingAutomaticDispatch = `d.automatic=1 AND (d.status IN ('submitting','unresolved','running') OR d.release_pending=1)`

func (s *Store) AutomaticDispatchWork(ctx context.Context) ([]AutomaticDispatchWork, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT p.project,b.id,b.base_url,b.platform_project,b.workflow_id,b.runner_id,b.enabled,b.version,
		a.id,a.name,a.scope,a.token_hash,COALESCE(d.request_id,''),COALESCE(d.target_snapshot,'')
		FROM auto_dispatch_policies p JOIN dispatch_bindings b ON b.id=p.binding_id
		LEFT JOIN dispatches d ON d.project=p.project AND `+pendingAutomaticDispatch+`
		JOIN agents a ON a.id=COALESCE(d.agent_id,p.agent_id) AND a.project=p.project
		WHERE a.scope IN ('write','admin') AND a.revoked IS NULL AND a.expires>?
		AND ((d.request_id IS NOT NULL AND d.cancel_requested=0 AND d.release_pending=0) OR
			(d.request_id IS NULL AND p.enabled=1 AND b.enabled=1 AND b.version=p.binding_version
			 AND EXISTS (SELECT 1 FROM tasks t WHERE t.project=p.project AND t.status='todo')))
		ORDER BY p.project`, s.now().UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var work []AutomaticDispatchWork
	for rows.Next() {
		var job AutomaticDispatchWork
		var project, request, snapshot string
		b, a := &job.Target, &job.Actor
		if err := rows.Scan(&project, &b.ID, &b.BaseURL, &b.PlatformProject, &b.WorkflowID, &b.RunnerID, &b.Enabled, &b.Version,
			&a.ID, &a.Name, &a.Scope, &a.credentialHash, &request, &snapshot); err != nil {
			return nil, err
		}
		a.Project, b.Project = project, project
		job.Recovery = request != ""
		if job.Recovery {
			if err := json.Unmarshal([]byte(snapshot), b); err != nil {
				return nil, err
			}
		} else {
			request = randomID("auto_")
		}
		job.Input = DispatchInput{ClaimInput: ClaimInput{Project: project}, RequestID: request,
			BaseURL: b.BaseURL, WorkflowID: b.WorkflowID, PlatformProject: b.PlatformProject}
		work = append(work, job)
	}
	return work, rows.Err()
}

func (s *Store) ReserveAutomaticDispatch(ctx context.Context, job AutomaticDispatchWork) (*Dispatch, error) {
	return s.reserveDispatch(ctx, job.Actor, job.Input, keyedDispatchPrefix, &job.Target)
}

func (s *Store) AutomaticDispatchPermitted(ctx context.Context, actor Actor, target DispatchBinding) (bool, error) {
	return automaticDispatchPermitted(ctx, s.db, actor, target, s.now().UnixMilli())
}

type autoDispatchQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func automaticDispatchPermitted(ctx context.Context, db autoDispatchQuery, actor Actor, target DispatchBinding, now int64) (bool, error) {
	var allowed bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM auto_dispatch_policies p JOIN dispatch_bindings b ON b.id=p.binding_id
		JOIN agents a ON a.id=p.agent_id AND a.project=p.project
		WHERE p.project=? AND p.enabled=1 AND b.enabled=1 AND b.version=p.binding_version AND b.id=? AND b.version=?
		AND a.id=? AND a.token_hash=? AND a.revoked IS NULL AND a.expires>? AND a.scope IN ('write','admin'))`,
		target.Project, target.ID, target.Version, actor.ID, actor.credentialHash, now).Scan(&allowed)
	return allowed, err
}

func (s *Store) AutoDispatchPolicy(ctx context.Context, owner Actor, project string) (AutoDispatchPolicy, error) {
	if err := ownerOnly(owner); err != nil {
		return AutoDispatchPolicy{}, err
	}
	if err := projectAccess(owner, project); err != nil {
		return AutoDispatchPolicy{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (AutoDispatchPolicy, error) {
		if err := requireProject(ctx, tx, project); err != nil {
			return AutoDispatchPolicy{}, err
		}
		return autoDispatchPolicy(ctx, tx, project)
	})
}

func autoDispatchPolicy(ctx context.Context, tx *sql.Tx, project string) (AutoDispatchPolicy, error) {
	policy := AutoDispatchPolicy{Project: project}
	err := tx.QueryRowContext(ctx, `SELECT binding_id,binding_version,agent_id,enabled FROM auto_dispatch_policies WHERE project=?`, project).
		Scan(&policy.BindingID, &policy.BindingVersion, &policy.AgentID, &policy.Enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return policy, nil
	}
	return policy, err
}

func (s *Store) PutAutoDispatchPolicy(ctx context.Context, owner Actor, in AutoDispatchPolicy) (AutoDispatchPolicy, error) {
	if err := ownerOnly(owner); err != nil {
		return AutoDispatchPolicy{}, err
	}
	if err := projectAccess(owner, in.Project); err != nil {
		return AutoDispatchPolicy{}, err
	}
	if in.BindingVersion != 0 || (in.Enabled && (!validID(in.BindingID) || !validID(in.AgentID))) {
		return AutoDispatchPolicy{}, fault("VALIDATION", "Enabling automatic dispatch requires a binding ID and an Agent ID.")
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (AutoDispatchPolicy, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return AutoDispatchPolicy{}, err
		}
		now := s.now().UnixMilli()
		if !in.Enabled {
			previous, err := autoDispatchPolicy(ctx, tx, in.Project)
			if err != nil || !previous.Enabled {
				return previous, err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE auto_dispatch_policies SET enabled=0 WHERE project=?`, in.Project); err != nil {
				return previous, err
			}
			previous.Enabled = false
			return previous, event(ctx, tx, in.Project, "", owner.ID, "dispatch_auto_disabled", "", now)
		}
		err := tx.QueryRowContext(ctx, `SELECT b.version FROM dispatch_bindings b JOIN agents a ON a.project=b.project
			WHERE b.id=? AND b.project=? AND b.enabled=1 AND a.id=? AND a.scope IN ('write','admin') AND a.revoked IS NULL AND a.expires>?`,
			in.BindingID, in.Project, in.AgentID, now).Scan(&in.BindingVersion)
		if errors.Is(err, sql.ErrNoRows) {
			return in, fault("FORBIDDEN", "An enabled binding and an active write Agent in this project are required.")
		}
		if err != nil {
			return in, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO auto_dispatch_policies(project,binding_id,binding_version,agent_id,enabled) VALUES(?,?,?,?,1)
			ON CONFLICT(project) DO UPDATE SET binding_id=excluded.binding_id,binding_version=excluded.binding_version,agent_id=excluded.agent_id,enabled=1`,
			in.Project, in.BindingID, in.BindingVersion, in.AgentID)
		if err != nil {
			return in, err
		}
		return in, event(ctx, tx, in.Project, "", owner.ID, "dispatch_auto_enabled", "", now)
	})
}
