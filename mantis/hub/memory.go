package hub

import (
	"context"
	"database/sql"
	"path"
	"regexp"
	"strings"
	"time"
)

const maxMemoryBytes = 256 * 1024

type MemoryQuery struct {
	Project string `json:"project"`
	Scope   string `json:"scope,omitempty"`
	TaskID  string `json:"task_id,omitempty"`
	Key     string `json:"key,omitempty"`
	Text    string `json:"text,omitempty"`
}
type MemoryInput struct {
	MemoryQuery
	Body            string `json:"body"`
	ExpectedVersion *int   `json:"expected_version,omitempty"`
	ClaimToken      string `json:"claim_token,omitempty"`
}
type Memory struct {
	MemoryQuery
	Body    string    `json:"body"`
	Owner   string    `json:"owner,omitempty"`
	Author  string    `json:"author"`
	Version int       `json:"version"`
	Created time.Time `json:"created_at"`
}

var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\b(?:bearer\s+|(?:api[_ -]?key|password|secret|access[_ -]?token)\s*[:=]\s*)[^\s,"';]{8,}`),
	regexp.MustCompile(`\b(?:mt_|claim_|enroll_)[a-fA-F0-9]{48,}\b`),
	regexp.MustCompile(`(?s)-----BEGIN [^-\n]*PRIVATE KEY-----.*?-----END [^-\n]*PRIVATE KEY-----`),
}

func sanitizeMemory(body string) string {
	for _, p := range secretPatterns {
		body = p.ReplaceAllString(body, "[REDACTED]")
	}
	return body
}

func validMemoryKey(key string) bool {
	if key == "" || len(key) > 512 || strings.ContainsAny(key, "\\\x00\r\n:") || path.IsAbs(key) || path.Clean(key) != key {
		return false
	}
	for _, part := range strings.Split(key, "/") {
		if part == ".." || part == "." || part == "" {
			return false
		}
	}
	return true
}

func (s *Store) PutMemory(ctx context.Context, actor Actor, in MemoryInput) (Memory, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return Memory{}, err
	}
	owner := ""
	switch in.Scope {
	case "", "project":
		in.Scope = "project"
	case "task":
		if in.TaskID == "" {
			return Memory{}, fault("VALIDATION", "Task memory requires a task.")
		}
	case "agent":
		owner = actor.ID
	case "file":
		if err := ownerOnly(actor); err != nil {
			return Memory{}, err
		}
	default:
		return Memory{}, fault("VALIDATION", "Unknown memory scope.")
	}
	if (in.Scope != "task" && in.TaskID != "") || !validMemoryKey(in.Key) || len(in.Body) > maxMemoryBytes || (in.Body == "" && in.Scope != "file") {
		return Memory{}, fault("VALIDATION", "Invalid memory key, scope or content.")
	}
	in.Body = sanitizeMemory(in.Body)
	in.Text = ""
	return inTx(ctx, s.db, func(tx *sql.Tx) (Memory, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return Memory{}, err
		}
		now := s.now().UnixMilli()
		if !actor.Owner {
			if err := requireActive(ctx, tx, actor, now); err != nil {
				return Memory{}, err
			}
		}
		if in.Scope == "task" {
			_, _, err := s.documentScope(ctx, tx, DocumentScope{Project: in.Project, TaskID: in.TaskID})
			if err != nil {
				return Memory{}, err
			}
			if !actor.Owner {
				if err := s.requireLease(ctx, tx, actor, LeaseInput{in.Project, in.TaskID, in.ClaimToken}, now); err != nil {
					return Memory{}, err
				}
				if err := s.renew(ctx, tx, in.TaskID, now); err != nil {
					return Memory{}, err
				}
			}
		}
		var version int
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version),0) FROM memories WHERE project=? AND task_id=? AND scope=? AND owner=? AND key=?`,
			in.Project, in.TaskID, in.Scope, owner, in.Key).Scan(&version); err != nil {
			return Memory{}, err
		}
		if in.ExpectedVersion != nil && *in.ExpectedVersion != version {
			return Memory{}, fault("CONFLICT", "Memory version changed.")
		}
		if version > 0 {
			var prior, author string
			var created int64
			if err := tx.QueryRowContext(ctx, `SELECT body,author,created FROM memories
				WHERE project=? AND task_id=? AND scope=? AND owner=? AND key=? AND version=?`,
				in.Project, in.TaskID, in.Scope, owner, in.Key, version).Scan(&prior, &author, &created); err != nil {
				return Memory{}, err
			}
			if prior == in.Body {
				return Memory{MemoryQuery: in.MemoryQuery, Body: prior, Owner: owner, Author: author, Version: version, Created: time.UnixMilli(created).UTC()}, nil
			}
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO memories(project,task_id,scope,owner,key,version,body,author,created)
			VALUES(?,?,?,?,?,?,?,?,?)`, in.Project, in.TaskID, in.Scope, owner, in.Key, version+1, in.Body, actor.ID, now)
		if err != nil {
			return Memory{}, err
		}
		if err := event(ctx, tx, in.Project, in.TaskID, actor.ID, "memory_saved", "", now); err != nil {
			return Memory{}, err
		}
		return Memory{MemoryQuery: in.MemoryQuery, Body: in.Body, Owner: owner, Author: actor.ID, Version: version + 1, Created: time.UnixMilli(now).UTC()}, nil
	})
}

func (s *Store) SearchMemory(ctx context.Context, actor Actor, in MemoryQuery) ([]Memory, error) {
	return s.memoryResults(ctx, actor, in, false)
}

func (s *Store) MemoryHistory(ctx context.Context, actor Actor, in MemoryQuery) ([]Memory, error) {
	if in.Scope == "" || !validMemoryKey(in.Key) {
		return nil, fault("VALIDATION", "Specify the memory scope and key.")
	}
	return s.memoryResults(ctx, actor, in, true)
}

func (s *Store) memoryResults(ctx context.Context, actor Actor, in MemoryQuery, history bool) ([]Memory, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if in.Scope == "file" && !actor.Owner {
		return nil, fault("FORBIDDEN", "Backup access requires the Owner.")
	}
	rows, err := s.db.QueryContext(ctx, `SELECT m.task_id,m.scope,m.owner,m.key,m.version,m.body,m.author,m.created
		FROM memories m WHERE project=? AND (?='' OR m.scope=?)
		AND (?='' OR m.task_id=?) AND (?='' OR m.key=?) AND (?='' OR instr(lower(m.body),lower(?))>0)
		AND (m.scope!='file' OR (? AND ?='file')) AND (m.scope!='agent' OR ? OR m.owner=?)
		AND (? OR m.version=(SELECT MAX(v.version) FROM memories v WHERE v.project=m.project
			AND v.task_id=m.task_id AND v.scope=m.scope AND v.owner=m.owner AND v.key=m.key))
		ORDER BY m.created DESC,m.key,m.version DESC LIMIT 100`, in.Project, in.Scope, in.Scope, in.TaskID, in.TaskID, in.Key, in.Key, in.Text, in.Text, actor.Owner, in.Scope, actor.Owner, actor.ID, history)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Memory{}
	for rows.Next() {
		m := Memory{MemoryQuery: MemoryQuery{Project: in.Project}}
		var at int64
		if err := rows.Scan(&m.TaskID, &m.Scope, &m.Owner, &m.Key, &m.Version, &m.Body, &m.Author, &at); err != nil {
			return nil, err
		}
		m.Created = time.UnixMilli(at).UTC()
		out = append(out, m)
	}
	return out, rows.Err()
}
