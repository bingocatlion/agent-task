// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"time"
)

// InstanceRegistration is populated by the trusted account registration handler.
type InstanceRegistration struct {
	OwnerUserID  string `json:"owner_user_id"`
	SessionID    string `json:"session_id"`
	Source       string `json:"source"`
	DefinitionID string `json:"definition_id,omitempty"`
}
type InstancePresence struct {
	InstanceRegistration
	ParentAgentID string     `json:"parent_agent_id,omitempty"`
	StartedAt     time.Time  `json:"started_at"`
	ExitedAt      *time.Time `json:"exited_at,omitempty"`
}

func InsertSessionInstance(ctx context.Context, tx *sql.Tx, id, project string, r InstanceRegistration, now int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO session_instances(agent_id,project,owner_user_id,session_id,parent_agent_id,source,definition_id,started_at)
 VALUES(?,?,?,?,(SELECT agent_id FROM session_instances WHERE project=? AND owner_user_id=? AND session_id=? AND parent_agent_id IS NULL),?,?,?)`,
		id, project, r.OwnerUserID, r.SessionID, project, r.OwnerUserID, r.SessionID, r.Source, r.DefinitionID, now)
	return err
}
func SessionInstances(ctx context.Context, tx *sql.Tx, project string) (map[string]*InstancePresence, error) {
	rows, err := tx.QueryContext(ctx, `SELECT agent_id,owner_user_id,session_id,COALESCE(parent_agent_id,''),source,definition_id,started_at,exited_at FROM session_instances WHERE project=?`, project)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]*InstancePresence{}
	for rows.Next() {
		var id string
		var started int64
		var ended sql.NullInt64
		var x InstancePresence
		if err := rows.Scan(&id, &x.OwnerUserID, &x.SessionID, &x.ParentAgentID, &x.Source, &x.DefinitionID, &started, &ended); err != nil {
			return nil, err
		}
		x.StartedAt = time.UnixMilli(started).UTC()
		if ended.Valid {
			t := time.UnixMilli(ended.Int64).UTC()
			x.ExitedAt = &t
		}
		out[id] = &x
	}
	return out, rows.Err()
}

// CheckLiveInstance requires the primary identity for lifecycle writes.
func CheckLiveInstance(ctx context.Context, tx *sql.Tx, id, project, digest string) error {
	var match int
	return tx.QueryRowContext(ctx, `SELECT 1 FROM session_instances i JOIN agents a ON a.id=i.agent_id
 WHERE i.agent_id=? AND i.project=? AND i.exited_at IS NULL AND a.token_hash=?`, id, project, digest).Scan(&match)
}
func MarkInstanceExit(ctx context.Context, tx *sql.Tx, id string, now int64) error {
	_, err := tx.ExecContext(ctx, "UPDATE session_instances SET exited_at=? WHERE agent_id=?", now, id)
	return err
}
