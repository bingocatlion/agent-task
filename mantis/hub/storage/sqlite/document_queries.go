// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

// ReadDocumentTaskChange resolves the document's parent from the actual task row.
func ReadDocumentTaskChange(ctx context.Context, tx *sql.Tx, project, task string) (string, error) {
	var change string
	err := tx.QueryRowContext(ctx, "SELECT change_key FROM tasks WHERE id=? AND project=?", task, project).Scan(&change)
	return change, err
}

// CheckPlanExists reports sql.ErrNoRows if the project has no matching change.
func CheckPlanExists(ctx context.Context, tx *sql.Tx, project, change string) error {
	var exists int
	return tx.QueryRowContext(ctx, "SELECT 1 FROM plans WHERE project=? AND change_key=?", project, change).Scan(&exists)
}

// NextDocumentVersion allocates a version in the caller's write transaction.
func NextDocumentVersion(ctx context.Context, tx *sql.Tx, ref storage.DocumentRef) (int, error) {
	var version int
	err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version),0)+1 FROM documents
		WHERE project=? AND change_key=? AND task_id=? AND name=?`,
		ref.Project, ref.Change, ref.TaskID, ref.Name).Scan(&version)
	return version, err
}

// EncryptedDocumentRevision keeps the ciphertext distinct from the public Document body.
type EncryptedDocumentRevision struct {
	storage.DocumentMeta
	Ciphertext []byte
}

// ReadDocumentRevision loads the requested version or the latest if version is zero.
func ReadDocumentRevision(ctx context.Context, tx *sql.Tx, ref storage.DocumentRef) (EncryptedDocumentRevision, error) {
	out := EncryptedDocumentRevision{DocumentMeta: storage.DocumentMeta{DocumentRef: ref}}
	var at int64
	err := tx.QueryRowContext(ctx, `SELECT version,media_type,content,content_size,author,created FROM documents
		WHERE project=? AND change_key=? AND task_id=? AND name=? AND (?=0 OR version=?) ORDER BY version DESC LIMIT 1`,
		ref.Project, ref.Change, ref.TaskID, ref.Name, ref.Version, ref.Version).
		Scan(&out.Version, &out.MediaType, &out.Ciphertext, &out.Size, &out.Author, &at)
	out.Created = time.UnixMilli(at).UTC()
	return out, err
}

// InsertDocumentRevision stores encrypted content under its immutable version.
func InsertDocumentRevision(ctx context.Context, tx *sql.Tx, meta storage.DocumentMeta, ciphertext []byte) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO documents(project,change_key,task_id,name,version,media_type,content,content_size,author,created)
		VALUES(?,?,?,?,?,?,?,?,?,?)`, meta.Project, meta.Change, meta.TaskID, meta.Name, meta.Version,
		meta.MediaType, ciphertext, meta.Size, meta.Author, meta.Created.UnixMilli())
	return err
}

func ListDocumentMetadata(ctx context.Context, tx *sql.Tx, scope storage.DocumentScope, includeParents bool) ([]storage.DocumentMeta, error) {
	rows, err := tx.QueryContext(ctx, `SELECT change_key,task_id,name,version,media_type,author,created,content_size
		FROM documents d WHERE project=? AND (
		  (change_key=? AND task_id=?) OR (? AND task_id='' AND (change_key=? OR change_key=''))
		) AND version=(SELECT MAX(v.version) FROM documents v WHERE v.project=d.project AND v.change_key=d.change_key
		  AND v.task_id=d.task_id AND v.name=d.name) ORDER BY change_key,task_id,name`,
		scope.Project, scope.Change, scope.TaskID, includeParents, scope.Change)
	if err != nil {
		return nil, err
	}
	out := []storage.DocumentMeta{}
	for rows.Next() {
		m := storage.DocumentMeta{DocumentRef: storage.DocumentRef{DocumentScope: storage.DocumentScope{Project: scope.Project}}}
		var at int64
		if err := rows.Scan(&m.Change, &m.TaskID, &m.Name, &m.Version, &m.MediaType, &m.Author, &at, &m.Size); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		m.Created = time.UnixMilli(at).UTC()
		out = append(out, m)
	}
	return out, rows.Err()
}
