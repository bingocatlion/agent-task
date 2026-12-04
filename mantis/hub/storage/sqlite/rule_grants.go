// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

func ReadRuleGrantSubject(ctx context.Context, tx *sql.Tx, in storage.RuleGrantActor, now int64) (digest string, active bool, err error) {
	err = tx.QueryRowContext(ctx, `SELECT token_hash,revoked IS NULL AND expires>? FROM agents
		WHERE project=? AND id=?`, now, in.Project, in.AgentID).Scan(&digest, &active)
	return
}

func PutRuleGrant(ctx context.Context, tx *sql.Tx, digest string, grant storage.RuleGrant, expected int64) (int64, error) {
	var version int64
	var err error
	if expected == 0 {
		err = tx.QueryRowContext(ctx, `INSERT INTO credential_grants
			(credential_hash,project,resource,resource_id,action,channel,enabled,version)
			VALUES(?,?,?,?,?,?,?,1) ON CONFLICT DO NOTHING RETURNING version`,
			digest, grant.Project, grant.Resource, grant.ResourceID, grant.Action, grant.Channel, grant.Enabled).Scan(&version)
	} else {
		err = tx.QueryRowContext(ctx, `UPDATE credential_grants SET enabled=?,version=version+1
			WHERE credential_hash=? AND project=? AND resource=? AND resource_id=? AND action=? AND channel=? AND version=?
			RETURNING version`, grant.Enabled, digest, grant.Project, grant.Resource, grant.ResourceID, grant.Action,
			grant.Channel, expected).Scan(&version)
	}
	return version, err
}

func ListRuleGrants(ctx context.Context, db *sql.DB, in storage.RuleGrantActor) ([]storage.RuleGrant, error) {
	rows, err := db.QueryContext(ctx, `SELECT g.resource,g.resource_id,g.action,g.channel,g.enabled,g.version
		FROM credential_grants g JOIN agents a ON a.token_hash=g.credential_hash AND a.project=g.project
		WHERE a.id=? AND g.project=? ORDER BY g.resource,g.resource_id,g.action,g.channel`, in.AgentID, in.Project)
	if err != nil {
		return nil, err
	}
	out := []storage.RuleGrant{}
	for rows.Next() {
		grant := storage.RuleGrant{RuleGrantActor: in}
		if err := rows.Scan(&grant.Resource, &grant.ResourceID, &grant.Action, &grant.Channel, &grant.Enabled, &grant.Version); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		out = append(out, grant)
	}
	return out, rows.Err()
}

func CheckRuleGrant(ctx context.Context, tx *sql.Tx, digest, project, resource, resourceID, action, channel string) error {
	var found int
	return tx.QueryRowContext(ctx, `SELECT 1 FROM credential_grants
		WHERE credential_hash=? AND project=? AND resource=? AND resource_id=? AND action=? AND channel=? AND enabled=1`,
		digest, project, resource, resourceID, action, channel).Scan(&found)
}

// DiscoverRuleGrants verifies the transport credential and resolves its tool grants in one snapshot.
func DiscoverRuleGrants(ctx context.Context, db *sql.DB, actor storage.RuntimeActor, digest string, now int64) (draft, override bool, err error) {
	err = db.QueryRowContext(ctx, `SELECT
		EXISTS(SELECT 1 FROM credential_grants g WHERE g.credential_hash=c.token_hash AND g.project=c.project
			AND g.resource=? AND g.action=? AND g.channel='mcp' AND g.enabled=1),
		EXISTS(SELECT 1 FROM credential_grants g WHERE g.credential_hash=c.token_hash AND g.project=c.project
			AND g.resource=? AND g.resource_id=c.project AND g.action=? AND g.channel='mcp' AND g.enabled=1)
		FROM agent_credential_access c
		WHERE c.token_hash=? AND c.agent_id=? AND c.project=? AND c.scope=? AND c.reviewer=?
		AND c.expires>? AND c.channel IN ('both',?)`, storage.RuleSetResource, storage.EditRuleDraft, storage.ProjectRuleResource,
		storage.EditRuleOverride, digest, actor.ID, actor.Project, actor.Scope, actor.Reviewer, now,
		storage.CredentialRequestChannel(ctx)).Scan(&draft, &override)
	return
}
