// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

type ContentIdentity struct {
	Namespace       string
	DocumentPending bool
	MemoryPending   bool
}

func ReadContentIdentity(ctx context.Context, q rowReader) (ContentIdentity, error) {
	var row ContentIdentity
	err := q.QueryRowContext(ctx, `SELECT namespace,document_cleanup_required,memory_cleanup_required
		FROM hub_content_identity WHERE singleton=1`).Scan(&row.Namespace, &row.DocumentPending, &row.MemoryPending)
	return row, err
}

type ContentKeyTag struct {
	ID  string
	Tag []byte
}

func ListContentKeyTags(ctx context.Context, tx *sql.Tx) ([]ContentKeyTag, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,verification_tag FROM hub_content_keys`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var tags []ContentKeyTag
	for rows.Next() {
		var tag ContentKeyTag
		if err := rows.Scan(&tag.ID, &tag.Tag); err != nil {
			return nil, err
		}
		tags = append(tags, tag)
	}
	return tags, rows.Err()
}

// RecordContentKeyTag retains the first verification tag for each key ID and returns it for verification.
func RecordContentKeyTag(ctx context.Context, tx *sql.Tx, id string, tag []byte) ([]byte, error) {
	if _, err := tx.ExecContext(ctx, `INSERT INTO hub_content_keys(id,verification_tag) VALUES(?,?) ON CONFLICT(id) DO NOTHING`, id, tag); err != nil {
		return nil, err
	}
	var stored []byte
	err := tx.QueryRowContext(ctx, `SELECT verification_tag FROM hub_content_keys WHERE id=?`, id).Scan(&stored)
	return stored, err
}

type LegacyDocument struct {
	Ref     storage.DocumentRef
	RowID   int64
	Content []byte
}

func ListLegacyDocuments(ctx context.Context, tx *sql.Tx, limit int) ([]LegacyDocument, error) {
	rows, err := tx.QueryContext(ctx, `SELECT rowid,project,change_key,task_id,name,version,content
		FROM documents WHERE content_size=-1 ORDER BY rowid LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []LegacyDocument
	for rows.Next() {
		var row LegacyDocument
		if err := rows.Scan(&row.RowID, &row.Ref.Project, &row.Ref.Change, &row.Ref.TaskID, &row.Ref.Name, &row.Ref.Version, &row.Content); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func ProtectDocument(ctx context.Context, tx *sql.Tx, rowID int64, ciphertext []byte, size int) error {
	_, err := tx.ExecContext(ctx, `UPDATE documents SET content=?,content_size=? WHERE rowid=?`, ciphertext, size, rowID)
	return err
}

func FinishContentProtection(ctx context.Context, db *sql.DB) error {
	const wait = 25 * time.Millisecond
	deadline := time.Now().Add(5 * time.Second)
	for {
		var busy, frames, written int
		if err := db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &frames, &written); err != nil {
			return err
		}
		if busy == 0 {
			break
		}
		if time.Now().After(deadline) {
			return errors.New("the Hub could not finish the content migration checkpoint")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	_, err := db.ExecContext(ctx, `UPDATE hub_content_identity SET document_cleanup_required=0,memory_cleanup_required=0 WHERE singleton=1`)
	return err
}
