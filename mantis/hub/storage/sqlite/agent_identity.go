// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

// AgentIdentity is the effective project role and permitted channel of a credential.
type AgentIdentity struct {
	storage.RuntimeActor
	Channel string
}

// ReadAgentIdentity uses WAL for recent activity and rechecks authority when updating it.
func ReadAgentIdentity(ctx context.Context, db *sql.DB, digest string, now int64) (AgentIdentity, error) {
	var identity AgentIdentity
	var lastUsed sql.NullInt64
	scan := func(row *sql.Row) error {
		return row.Scan(&identity.ID, &identity.Project, &identity.Name, &identity.Scope, &identity.Reviewer,
			&identity.Channel, &identity.CredentialPolicy, &lastUsed)
	}
	lookup := func() error {
		return scan(db.QueryRowContext(ctx, `SELECT a.id,c.project,a.name,c.scope,c.reviewer,c.channel,c.permission_policy,a.last_used
			FROM agent_credential_access c JOIN agents a ON a.id=c.agent_id
			WHERE c.token_hash=? AND c.expires>? AND a.revoked IS NULL`, digest, now))
	}
	err := lookup()
	observeBefore := now - storage.AgentCredentialObservationInterval.Milliseconds()
	if err == nil && (!lastUsed.Valid || lastUsed.Int64 <= observeBefore) && storage.AllowsCredentialChannel(ctx, identity.Channel) {
		err = scan(db.QueryRowContext(ctx, `WITH candidate AS MATERIALIZED (
			SELECT agent_id,channel,project,scope,reviewer,permission_policy FROM agent_credential_access WHERE token_hash=? AND expires>?
		) UPDATE agents SET last_used=CASE WHEN (SELECT channel FROM candidate) IN ('both',?)
			AND (last_used IS NULL OR last_used<=?) THEN ? ELSE last_used END
		WHERE revoked IS NULL AND id=(SELECT agent_id FROM candidate)
		RETURNING id,(SELECT project FROM candidate),name,(SELECT scope FROM candidate),
			(SELECT reviewer FROM candidate),(SELECT channel FROM candidate),(SELECT permission_policy FROM candidate),last_used`,
			digest, now, storage.CredentialRequestChannel(ctx), observeBefore, now))
		if IsCutoverWriteBlocked(err) {
			err = lookup()
		}
	}
	return identity, err
}

// ReadAgentCredentialPolicy matches the effective role against the caller's snapshot.
func ReadAgentCredentialPolicy(ctx context.Context, tx *sql.Tx, actor storage.RuntimeActor, digest string, now int64) (string, error) {
	var policy string
	err := tx.QueryRowContext(ctx, `SELECT permission_policy FROM agent_credential_access
		WHERE agent_id=? AND project=? AND scope=? AND reviewer=? AND token_hash=? AND expires>? AND channel IN ('both',?)`,
		actor.ID, actor.Project, actor.Scope, actor.Reviewer, digest, now, storage.CredentialRequestChannel(ctx)).Scan(&policy)
	return policy, err
}

// CredentialObservationDue checks the per-credential activity timestamp before requesting a writer.
func CredentialObservationDue(ctx context.Context, tx *sql.Tx, digest string, now int64) (bool, error) {
	var due bool
	err := tx.QueryRowContext(ctx, "SELECT last_used IS NULL OR last_used<=? FROM agent_credentials WHERE token_hash=?",
		now-storage.AgentCredentialObservationInterval.Milliseconds(), digest).Scan(&due)
	return due, err
}

// ObserveCredential updates per-credential activity only at the end of the observation interval.
func ObserveCredential(ctx context.Context, tx *sql.Tx, digest string, now int64) error {
	_, err := tx.ExecContext(ctx, `UPDATE agent_credentials SET last_used=?
		WHERE token_hash=? AND (last_used IS NULL OR last_used<=?)`,
		now, digest, now-storage.AgentCredentialObservationInterval.Milliseconds())
	return err
}

// InsertAgent installs an identity and its initial credential digest in an existing project.
func InsertAgent(ctx context.Context, tx *sql.Tx, agent storage.RuntimeActor, digest string, expires int64) (bool, error) {
	result, err := tx.ExecContext(ctx, `INSERT INTO agents(id,project,name,scope,token_hash,expires,reviewer)
		SELECT ?,id,?,?,?,?,? FROM projects WHERE id=?`,
		agent.ID, agent.Name, agent.Scope, digest, expires, agent.Reviewer, agent.Project)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count != 0, err
}

// DeactivateAgent returns the home project and whether this transaction changed the identity.
func DeactivateAgent(ctx context.Context, tx *sql.Tx, agent string, now int64) (string, bool, error) {
	var project string
	err := tx.QueryRowContext(ctx, `UPDATE agents SET revoked=? WHERE id=? AND revoked IS NULL RETURNING project`, now, agent).Scan(&project)
	if errors.Is(err, sql.ErrNoRows) {
		project, err = ReadAgentHome(ctx, tx, agent)
		return project, false, err
	}
	return project, err == nil, err
}

func ReadAgentHome(ctx context.Context, tx *sql.Tx, agent string) (string, error) {
	var project string
	err := tx.QueryRowContext(ctx, "SELECT project FROM agents WHERE id=?", agent).Scan(&project)
	return project, err
}

// UpdateAgentPresence preserves previously supplied fields when the new values are empty.
func UpdateAgentPresence(ctx context.Context, tx *sql.Tx, agent string, presence storage.RuntimePresence) error {
	_, err := tx.ExecContext(ctx, `UPDATE agents SET machine=COALESCE(NULLIF(?,''),machine),
		model=COALESCE(NULLIF(?,''),model) WHERE id=?`, presence.Machine, presence.Model, agent)
	return err
}

// ObserveAgentHeartbeat updates lease activity monotonically in the caller's transaction.
func ObserveAgentHeartbeat(ctx context.Context, tx *sql.Tx, agent string, now int64, presence storage.RuntimePresence) error {
	_, err := tx.ExecContext(ctx, `UPDATE agents SET last_heartbeat=MAX(COALESCE(last_heartbeat,?),?),
		machine=COALESCE(NULLIF(?,''),machine),model=COALESCE(NULLIF(?,''),model) WHERE id=?`,
		now, now, presence.Machine, presence.Model, agent)
	return err
}

type ProjectAgentPresence struct {
	storage.RuntimeProjectAgent
	LastUsed *time.Time
	Disabled bool
}

// ListProjectAgentPresence reads access and activity metadata from one authorized snapshot.
func ListProjectAgentPresence(ctx context.Context, tx *sql.Tx, project string, now int64) ([]ProjectAgentPresence, error) {
	rows, err := tx.QueryContext(ctx, `SELECT a.id,a.name,g.scope,g.reviewer,a.machine,a.model,a.last_used,a.last_heartbeat,
		a.expires,a.revoked,(SELECT MAX(c.expires) FROM agent_credential_access c WHERE c.agent_id=a.id AND c.project=g.project),
		COALESCE((SELECT t.id FROM tasks t WHERE t.claimed_by=a.id AND t.status='doing'
		AND t.project=g.project AND t.lease_until>? ORDER BY t.lease_until DESC LIMIT 1),'')
		FROM agents a JOIN agent_project_access g ON g.agent_id=a.id
		WHERE g.project=? AND g.enabled=1 ORDER BY a.name,a.id`, now, project)
	if err != nil {
		return nil, err
	}
	var out []ProjectAgentPresence
	for rows.Next() {
		var item ProjectAgentPresence
		var used, last, revoked, credentialExpiry sql.NullInt64
		var expiry int64
		if err := rows.Scan(&item.ID, &item.Name, &item.Scope, &item.Reviewer, &item.Machine, &item.Model,
			&used, &last, &expiry, &revoked, &credentialExpiry, &item.TaskID); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		if credentialExpiry.Valid {
			expiry = credentialExpiry.Int64
		}
		if used.Valid {
			at := time.UnixMilli(used.Int64).UTC()
			item.LastUsed = &at
		}
		if last.Valid {
			at := time.UnixMilli(last.Int64).UTC()
			item.LastHeartbeat = &at
		}
		item.Expires = time.UnixMilli(expiry).UTC()
		item.Disabled = revoked.Valid || !credentialExpiry.Valid
		out = append(out, item)
	}
	return out, rows.Err()
}
