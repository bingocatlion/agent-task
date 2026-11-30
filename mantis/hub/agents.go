package hub

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

type EnrollInput struct {
	Code string `json:"code"`
	Name string `json:"name"`
}
type EnrollCode struct {
	Code    string    `json:"code"`
	Expires time.Time `json:"expires_at"`
}
type PresenceInput struct {
	Machine string `json:"machine,omitempty"`
	Model   string `json:"model,omitempty"`
}
type Presence struct {
	Actor
	Machine       string     `json:"machine"`
	Model         string     `json:"model"`
	TaskID        string     `json:"task_id,omitempty"`
	LastUsed      *time.Time `json:"last_used_at,omitempty"`
	LastHeartbeat *time.Time `json:"last_heartbeat_at,omitempty"`
	Expires       time.Time  `json:"expires_at"`
	State         string     `json:"state"`
}

func agentScope(scope string) (string, error) {
	if scope == "" {
		scope = "write"
	}
	if scope != "read" && scope != "write" && scope != "admin" {
		return "", fault("VALIDATION", "Scope must be read, write, or admin.")
	}
	return scope, nil
}
func (s *Store) issueInTx(ctx context.Context, tx *sql.Tx, in AgentInput) (IssuedAgent, error) {
	if strings.TrimSpace(in.Name) == "" || len(in.Name) > 128 {
		return IssuedAgent{}, fault("VALIDATION", "An Agent name is required.")
	}
	scope, err := agentScope(in.Scope)
	if err != nil {
		return IssuedAgent{}, err
	}
	key := randomID("mt_")
	out := IssuedAgent{Actor: Actor{ID: randomID("a_"), Project: in.Project, Name: in.Name, Scope: scope, credentialHash: hash(key)}, Token: key, Expires: s.now().UTC().Add(tokenLifetime)}
	res, err := tx.ExecContext(ctx, `INSERT INTO agents(id,project,name,scope,token_hash,expires)
		SELECT ?,id,?,?,?,? FROM projects WHERE id=?`, out.ID, out.Name, scope, out.credentialHash, out.Expires.UnixMilli(), out.Project)
	if err != nil {
		return IssuedAgent{}, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return IssuedAgent{}, err
	}
	if n == 0 {
		return IssuedAgent{}, fault("NOT_FOUND", "Project not found.")
	}
	return out, nil
}

func (s *Store) RotateAgent(ctx context.Context, actor Actor, id string) (IssuedAgent, error) {
	if err := ownerOnly(actor); err != nil {
		return IssuedAgent{}, err
	}
	key := randomID("mt_")
	out := IssuedAgent{Actor: Actor{ID: id, credentialHash: hash(key)}, Token: key, Expires: s.now().UTC().Add(tokenLifetime)}
	err := s.db.QueryRowContext(ctx, `UPDATE agents SET token_hash=?,expires=?,revoked=NULL,last_used=NULL
		WHERE id=? RETURNING project,name,scope`, out.credentialHash, out.Expires.UnixMilli(), id).Scan(&out.Project, &out.Name, &out.Scope)
	if errors.Is(err, sql.ErrNoRows) {
		err = fault("NOT_FOUND", "Agent not found.")
	}
	return out, err
}

func (s *Store) CreateEnrollment(ctx context.Context, actor Actor, in AgentInput) (EnrollCode, error) {
	if err := ownerOnly(actor); err != nil {
		return EnrollCode{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return EnrollCode{}, err
	}
	scope, err := agentScope(in.Scope)
	if err != nil {
		return EnrollCode{}, err
	}
	out := EnrollCode{Code: randomID("enroll_"), Expires: s.now().UTC().Add(24 * time.Hour)}
	res, err := s.db.ExecContext(ctx, `INSERT INTO enrollments(code_hash,project,scope,expires)
		SELECT ?,id,?,? FROM projects WHERE id=?`, hash(out.Code), scope, out.Expires.UnixMilli(), in.Project)
	if err != nil {
		return EnrollCode{}, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return EnrollCode{}, err
	}
	if n == 0 {
		return EnrollCode{}, fault("NOT_FOUND", "Project not found.")
	}
	return out, nil
}

func (s *Store) Enroll(ctx context.Context, in EnrollInput) (IssuedAgent, error) {
	if !validOwnerKey(in.Code) {
		return IssuedAgent{}, fault("UNAUTHORIZED", "Enrollment code is invalid or already used.")
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (IssuedAgent, error) {
		now := s.now().UnixMilli()
		var agent AgentInput
		agent.Name = in.Name
		err := tx.QueryRowContext(ctx, `UPDATE enrollments SET used=? WHERE code_hash=? AND used IS NULL AND expires>?
			RETURNING project,scope`, now, hash(in.Code), now).Scan(&agent.Project, &agent.Scope)
		if errors.Is(err, sql.ErrNoRows) {
			return IssuedAgent{}, fault("UNAUTHORIZED", "Enrollment code is invalid or already used.")
		}
		if err != nil {
			return IssuedAgent{}, err
		}
		return s.issueInTx(ctx, tx, agent)
	})
}

func (s *Store) Identify(ctx context.Context, actor Actor, p PresenceInput) (Actor, error) {
	if actor.Owner || p == (PresenceInput{}) {
		return actor, nil
	}
	if len(p.Machine) > 128 || len(p.Model) > 128 {
		return Actor{}, fault("VALIDATION", "Machine and model must be at most 128 bytes.")
	}
	_, err := s.db.ExecContext(ctx, `UPDATE agents SET machine=CASE WHEN ?='' THEN machine ELSE ? END,
		model=CASE WHEN ?='' THEN model ELSE ? END WHERE id=? AND token_hash=? AND revoked IS NULL`,
		p.Machine, p.Machine, p.Model, p.Model, actor.ID, actor.credentialHash)
	return actor, err
}

func recordHeartbeat(ctx context.Context, tx *sql.Tx, id string, now int64) error {
	_, err := tx.ExecContext(ctx, "UPDATE agents SET last_heartbeat=? WHERE id=?", now, id)
	return err
}
func nullTime(n sql.NullInt64) *time.Time {
	if !n.Valid {
		return nil
	}
	t := time.UnixMilli(n.Int64).UTC()
	return &t
}

func (s *Store) Agents(ctx context.Context, actor Actor, project string) ([]Presence, error) {
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	now := s.now()
	rows, err := s.db.QueryContext(ctx, `SELECT a.id,a.name,a.scope,a.machine,a.model,a.last_used,a.last_heartbeat,
		a.expires,a.revoked,COALESCE((SELECT t.id FROM tasks t WHERE t.claimed_by=a.id AND t.status='doing'
		AND t.lease_until>? ORDER BY t.lease_until DESC LIMIT 1),'')
		FROM agents a WHERE a.project=? ORDER BY a.name,a.id`, now.UnixMilli(), project)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Presence{}
	for rows.Next() {
		p := Presence{Actor: Actor{Project: project}, State: "offline"}
		var used, last, revoked sql.NullInt64
		var expiry int64
		if err := rows.Scan(&p.ID, &p.Name, &p.Scope, &p.Machine, &p.Model, &used, &last, &expiry, &revoked, &p.TaskID); err != nil {
			return nil, err
		}
		p.LastUsed, p.LastHeartbeat, p.Expires = nullTime(used), nullTime(last), time.UnixMilli(expiry).UTC()
		switch {
		case revoked.Valid || !p.Expires.After(now):
			p.State = "disabled"
		case p.TaskID != "":
			p.State = "doing"
		case p.LastUsed != nil && now.Sub(*p.LastUsed) < 5*time.Minute:
			p.State = "online"
		}
		out = append(out, p)
	}
	return out, rows.Err()
}
