// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

const managedConsoleSchemaVersion = 66

func ManagedConsoleAvailable(ctx context.Context, db cutoverReader) (bool, error) {
	var version int
	err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version)
	return version >= managedConsoleSchemaVersion, err
}

func requireManagedConsoleCutoverSupport(ctx context.Context, db cutoverReader, version int) error {
	if version < managedConsoleSchemaVersion {
		return nil
	}
	var exists bool
	err := db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM managed_console_sessions)").Scan(&exists)
	if err == nil && exists {
		return errors.New("target does not yet support SQLite managed console sessions and their authority fences")
	}
	return err
}

type ManagedConsoleSession = storage.ManagedConsoleSession

type ManagedConsoleAuthority struct {
	Expires      int64
	GrantVersion int64
}

// ReadManagedConsoleAuthority fences the sponsoring credential and grant version.
// A managed session cannot in turn sponsor new console identities.
func ReadManagedConsoleAuthority(ctx context.Context, tx *sql.Tx, project, sponsor, digest string, now int64) (ManagedConsoleAuthority, error) {
	var authority ManagedConsoleAuthority
	err := tx.QueryRowContext(ctx, `SELECT c.expires,CASE WHEN a.project=c.project THEN a.home_grant_version ELSE g.version END
		FROM agent_credential_access c
		JOIN agents a ON a.id=c.agent_id
		LEFT JOIN agent_project_grants g ON g.agent_id=c.agent_id AND g.project=c.project
		WHERE c.agent_id=? AND c.project=? AND c.token_hash=? AND c.expires>?
		  AND c.scope IN ('write','admin') AND c.reviewer=0 AND c.permission_policy=''
		  AND c.channel IN ('both','rest')
		  AND NOT EXISTS (SELECT 1 FROM managed_console_sessions m WHERE m.agent_id=c.agent_id)`,
		sponsor, project, digest, now).Scan(&authority.Expires, &authority.GrantVersion)
	return authority, err
}

func InsertManagedConsoleSession(ctx context.Context, tx *sql.Tx, project, agent string, account int64, sponsor, digest string, grantVersion, expires int64) error {
	if _, err := tx.ExecContext(ctx, `UPDATE agents SET expires=? WHERE id=?`, expires, agent); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO managed_console_sessions
		(agent_id,project,account_id,sponsor_agent_id,sponsor_token_hash,sponsor_grant_version,expires_at)
		VALUES(?,?,?,?,?,?,?)`, agent, project, account, sponsor, digest, grantVersion, expires)
	return err
}

// ReadManagedConsoleSessions reads only the active account's own instance metadata.
// The optional exact ID is used for ownership-scoped revocation.
func ReadManagedConsoleSessions(ctx context.Context, tx *sql.Tx, project string, account int64, after, exact string, limit int, now int64) ([]ManagedConsoleSession, error) {
	seek := "m.agent_id>:after"
	if exact != "" {
		seek = "m.agent_id=:after"
		after = exact
	}
	rows, err := tx.QueryContext(ctx, `SELECT a.id,m.project,i.session_id,i.started_at,m.expires_at,
		CASE WHEN a.revoked IS NOT NULL OR i.exited_at IS NOT NULL THEN 'revoked'
			WHEN m.expires_at<=:now THEN 'expired'
			WHEN EXISTS (SELECT 1 FROM agent_credential_access c
				WHERE c.agent_id=a.id AND c.project=m.project AND c.expires>:now) THEN 'active'
			ELSE 'inactive' END
		FROM managed_console_sessions m
		JOIN session_instances i ON i.agent_id=m.agent_id
		JOIN agents a ON a.id=m.agent_id
		WHERE m.project=:project AND m.account_id=:account AND `+seek+` ORDER BY m.agent_id LIMIT :limit`,
		sql.Named("project", project), sql.Named("account", account), sql.Named("after", after), sql.Named("limit", limit), sql.Named("now", now))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ManagedConsoleSession{}
	for rows.Next() {
		var item ManagedConsoleSession
		var started, expires int64
		if err := rows.Scan(&item.ID, &item.Project, &item.SessionID, &started, &expires, &item.State); err != nil {
			return nil, err
		}
		item.StartedAt = time.UnixMilli(started).UTC()
		item.ExpiresAt = time.UnixMilli(expires).UTC()
		out = append(out, item)
	}
	return out, rows.Err()
}
