package hub

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"strings"
	"time"
)

const maxDocumentBytes = 1024 * 1024

type DocumentScope struct {
	Project string `json:"project"`
	Change  string `json:"change,omitempty"`
	TaskID  string `json:"task_id,omitempty"`
}
type DocumentRef struct {
	DocumentScope
	Name    string `json:"name"`
	Version int    `json:"version,omitempty"`
}
type DocumentInput struct {
	DocumentRef
	MediaType  string `json:"media_type"`
	Content    string `json:"content"` // Base64-encoded document bytes.
	ClaimToken string `json:"claim_token,omitempty"`
}
type DocumentMeta struct {
	DocumentRef
	MediaType string    `json:"media_type"`
	Author    string    `json:"author"`
	Created   time.Time `json:"created_at"`
	Size      int       `json:"size"`
}
type Document struct {
	DocumentMeta
	Content []byte `json:"content"`
}

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func (s *Store) documentScope(ctx context.Context, tx *sql.Tx, scope DocumentScope) (DocumentScope, string, error) {
	if scope.TaskID != "" {
		var taskChange, status string
		err := tx.QueryRowContext(ctx, "SELECT change_key,status FROM tasks WHERE id=? AND project=?", scope.TaskID, scope.Project).Scan(&taskChange, &status)
		if errors.Is(err, sql.ErrNoRows) {
			return scope, "", fault("NOT_FOUND", "Task not found.")
		}
		if err != nil {
			return scope, "", err
		}
		if scope.Change != "" && scope.Change != taskChange {
			return scope, "", fault("VALIDATION", "The task belongs to a different change.")
		}
		scope.Change = taskChange
		return scope, status, nil
	}
	if scope.Change != "" {
		var exists int
		err := tx.QueryRowContext(ctx, "SELECT 1 FROM plans WHERE project=? AND change_key=?", scope.Project, scope.Change).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return scope, "", fault("NOT_FOUND", "Change not found.")
		}
		return scope, "", err
	}
	return scope, "", requireProject(ctx, tx, scope.Project)
}

func writeAccess(actor Actor, project string) error {
	if err := projectAccess(actor, project); err != nil {
		return err
	}
	if !actor.Owner && actor.Scope == "read" {
		return fault("FORBIDDEN", "Write permission is required.")
	}
	return nil
}

func (s *Store) PutDocument(ctx context.Context, actor Actor, in DocumentInput) (DocumentMeta, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return DocumentMeta{}, err
	}
	if !validID(in.Name) || len(in.Content) == 0 || len(in.Content) > base64.StdEncoding.EncodedLen(maxDocumentBytes) || len(in.MediaType) > 128 || strings.ContainsAny(in.MediaType, "\r\n") {
		return DocumentMeta{}, fault("VALIDATION", "Use a safe name, media type, and content up to 1 MiB.")
	}
	content, err := base64.StdEncoding.Strict().DecodeString(in.Content)
	if err != nil || len(content) == 0 || len(content) > maxDocumentBytes {
		return DocumentMeta{}, fault("VALIDATION", "Document content must be base64-encoded and at most 1 MiB.")
	}
	if in.MediaType == "" {
		in.MediaType = "application/octet-stream"
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (DocumentMeta, error) {
		now := s.now().UnixMilli()
		scope, _, err := s.documentScope(ctx, tx, in.DocumentScope)
		if err != nil {
			return DocumentMeta{}, err
		}
		if !actor.Owner {
			if err := requireActive(ctx, tx, actor, now); err != nil {
				return DocumentMeta{}, err
			}
			if in.TaskID != "" {
				if err := s.requireLease(ctx, tx, actor, LeaseInput{Project: in.Project, TaskID: in.TaskID, ClaimToken: in.ClaimToken}, now); err != nil {
					return DocumentMeta{}, err
				}
				if err := s.renew(ctx, tx, in.TaskID, now); err != nil {
					return DocumentMeta{}, err
				}
			}
		}
		out := DocumentMeta{DocumentRef: DocumentRef{DocumentScope: scope, Name: in.Name}, MediaType: in.MediaType, Author: actor.ID, Created: time.UnixMilli(now).UTC(), Size: len(content)}
		err = tx.QueryRowContext(ctx, `INSERT INTO documents(project,change_key,task_id,name,version,media_type,content,author,created)
			VALUES(?,?,?,?,(SELECT COALESCE(MAX(version),0)+1 FROM documents WHERE project=? AND change_key=? AND task_id=? AND name=?),?,?,?,?)
			RETURNING version`, scope.Project, scope.Change, scope.TaskID, in.Name, scope.Project, scope.Change, scope.TaskID, in.Name,
			in.MediaType, content, actor.ID, now).Scan(&out.Version)
		if err != nil {
			return DocumentMeta{}, err
		}
		if err := event(ctx, tx, scope.Project, scope.TaskID, actor.ID, "document_saved", "", now); err != nil {
			return DocumentMeta{}, err
		}
		return out, nil
	})
}

func listDocuments(ctx context.Context, q queryer, scope DocumentScope, includeParents bool) ([]DocumentMeta, error) {
	rows, err := q.QueryContext(ctx, `SELECT change_key,task_id,name,version,media_type,author,created,LENGTH(content)
		FROM documents d WHERE project=? AND (
		  (change_key=? AND task_id=?) OR (? AND task_id='' AND (change_key=? OR change_key=''))
		) AND version=(SELECT MAX(v.version) FROM documents v WHERE v.project=d.project AND v.change_key=d.change_key
		  AND v.task_id=d.task_id AND v.name=d.name) ORDER BY change_key,task_id,name`,
		scope.Project, scope.Change, scope.TaskID, includeParents, scope.Change)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DocumentMeta{}
	for rows.Next() {
		m := DocumentMeta{DocumentRef: DocumentRef{DocumentScope: DocumentScope{Project: scope.Project}}}
		var at int64
		if err := rows.Scan(&m.Change, &m.TaskID, &m.Name, &m.Version, &m.MediaType, &m.Author, &at, &m.Size); err != nil {
			return nil, err
		}
		m.Created = time.UnixMilli(at).UTC()
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) ListDocuments(ctx context.Context, actor Actor, scope DocumentScope) ([]DocumentMeta, error) {
	if err := projectAccess(actor, scope.Project); err != nil {
		return nil, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) ([]DocumentMeta, error) {
		scope, _, err := s.documentScope(ctx, tx, scope)
		if err != nil {
			return nil, err
		}
		return listDocuments(ctx, tx, scope, false)
	})
}

func (s *Store) GetDocument(ctx context.Context, actor Actor, ref DocumentRef) (Document, error) {
	if err := projectAccess(actor, ref.Project); err != nil {
		return Document{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (Document, error) {
		scope, _, err := s.documentScope(ctx, tx, ref.DocumentScope)
		if err != nil {
			return Document{}, err
		}
		ref.DocumentScope = scope
		d := Document{DocumentMeta: DocumentMeta{DocumentRef: ref}}
		var at int64
		err = tx.QueryRowContext(ctx, `SELECT version,media_type,content,author,created FROM documents
			WHERE project=? AND change_key=? AND task_id=? AND name=? AND (?=0 OR version=?) ORDER BY version DESC LIMIT 1`,
			scope.Project, scope.Change, scope.TaskID, ref.Name, ref.Version, ref.Version).Scan(&d.Version, &d.MediaType, &d.Content, &d.Author, &at)
		if errors.Is(err, sql.ErrNoRows) {
			return Document{}, fault("NOT_FOUND", "Document not found.")
		}
		if err != nil {
			return Document{}, err
		}
		d.Created, d.Size = time.UnixMilli(at).UTC(), len(d.Content)
		return d, nil
	})
}
