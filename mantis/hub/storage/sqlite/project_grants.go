// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

// ListAgentProjectGrants reads both primary and additional project grants.
func ListAgentProjectGrants(ctx context.Context, tx *sql.Tx, agent string) (_ []storage.AgentProjectGrant, resultErr error) {
	rows, err := tx.QueryContext(ctx, `SELECT project,scope,reviewer,enabled,primary_grant,version
		FROM agent_project_access WHERE agent_id=? ORDER BY project`, agent)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := rows.Close(); err != nil {
			resultErr = errors.Join(resultErr, err)
		}
	}()
	items := []storage.AgentProjectGrant{}
	for rows.Next() {
		var item storage.AgentProjectGrant
		if err := rows.Scan(&item.Project, &item.Scope, &item.Reviewer, &item.Enabled, &item.Primary, &item.Version); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// ReadAgentProjectGrant reads the current version in the caller's transaction.
func ReadAgentProjectGrant(ctx context.Context, tx *sql.Tx, agent, project string) (storage.AgentProjectGrant, error) {
	grant := storage.AgentProjectGrant{Project: project}
	err := tx.QueryRowContext(ctx, `SELECT scope,reviewer,enabled,primary_grant,version FROM agent_project_access
		WHERE agent_id=? AND project=?`, agent, project).
		Scan(&grant.Scope, &grant.Reviewer, &grant.Enabled, &grant.Primary, &grant.Version)
	return grant, err
}

// StoreAgentProjectGrant writes a version already checked by the caller in this transaction.
func StoreAgentProjectGrant(ctx context.Context, tx *sql.Tx, agent string, grant storage.AgentProjectGrant) error {
	if grant.Primary {
		_, err := tx.ExecContext(ctx, "UPDATE agents SET scope=?,reviewer=?,home_grant_version=? WHERE id=?",
			grant.Scope, grant.Reviewer, grant.Version, agent)
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO agent_project_grants(agent_id,project,scope,reviewer,enabled,version) VALUES(?,?,?,?,?,?)
		ON CONFLICT(agent_id,project) DO UPDATE SET scope=excluded.scope,reviewer=excluded.reviewer,enabled=excluded.enabled,version=excluded.version`,
		agent, grant.Project, grant.Scope, grant.Reviewer, grant.Enabled, grant.Version)
	return err
}

// FenceAgentProjectGrant applies the restrictions of a changed grant before the transaction commits.
func FenceAgentProjectGrant(ctx context.Context, tx *sql.Tx, agent string, grant storage.AgentProjectGrant, at int64) error {
	if grant.Scope == "read" || !grant.Enabled {
		if _, err := tx.ExecContext(ctx, "UPDATE auto_dispatch_policies SET enabled=0 WHERE project=? AND agent_id=? AND enabled=1",
			grant.Project, agent); err != nil {
			return err
		}
	}
	if grant.Enabled {
		return nil
	}
	if _, err := tx.ExecContext(ctx, "UPDATE agent_credentials SET revoked=? WHERE agent_id=? AND project=? AND revoked IS NULL",
		at, agent, grant.Project); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE repository_ref_policies SET version=version+1 WHERE repository_id IN (
		SELECT g.repository_id FROM repository_ref_grants g JOIN repository_bindings r ON r.id=g.repository_id
		WHERE g.agent_id=? AND r.project=?)`, agent, grant.Project); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `DELETE FROM repository_ref_grants WHERE agent_id=? AND repository_id IN
		(SELECT id FROM repository_bindings WHERE project=?)`, agent, grant.Project)
	return err
}
