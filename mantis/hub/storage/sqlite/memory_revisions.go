// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"time"

	"mantis.local/mantis/hub/storage"
)

const memoryCoordinateFilter = `m.project=? AND m.task_id=? AND m.scope=? AND m.owner=? AND m.key=?`

// EncryptedMemoryRevision keeps the persisted bytes separate from the public body.
type EncryptedMemoryRevision struct {
	storage.MemoryRef
	Author     string
	Created    time.Time
	Ciphertext []byte
	Size       int
}

// ReadMemoryHead includes retired versions so writers can preserve version numbering.
func ReadMemoryHead(ctx context.Context, tx *sql.Tx, ref storage.MemoryRef) (EncryptedMemoryRevision, int, error) {
	ref.Version = 0
	out := EncryptedMemoryRevision{MemoryRef: ref}
	var at int64
	var retired int
	err := tx.QueryRowContext(ctx, `SELECT m.version,m.author,m.body,m.body_size,m.created,COALESCE(t.through_version,0)
		FROM memories m`+MemoryJoinTombstone+` WHERE `+memoryCoordinateFilter+` ORDER BY m.version DESC LIMIT 1`,
		ref.Project, ref.TaskID, ref.Scope, ref.Owner, ref.Key).
		Scan(&out.Version, &out.Author, &out.Ciphertext, &out.Size, &at, &retired)
	out.Created = time.UnixMilli(at).UTC()
	return out, retired, err
}

// ReadVisibleMemoryRevision only returns revisions above the tombstone.
func ReadVisibleMemoryRevision(ctx context.Context, tx *sql.Tx, ref storage.MemoryRef) (EncryptedMemoryRevision, error) {
	out := EncryptedMemoryRevision{MemoryRef: ref}
	var at int64
	err := tx.QueryRowContext(ctx, `SELECT m.version,m.author,m.body,m.body_size,m.created FROM memories m`+MemoryJoinTombstone+
		` WHERE `+memoryCoordinateFilter+` AND `+MemoryVisibleVersion+` AND (?=0 OR m.version=?) ORDER BY m.version DESC LIMIT 1`,
		ref.Project, ref.TaskID, ref.Scope, ref.Owner, ref.Key, ref.Version, ref.Version).
		Scan(&out.Version, &out.Author, &out.Ciphertext, &out.Size, &at)
	out.Created = time.UnixMilli(at).UTC()
	return out, err
}

// InsertMemoryRevision appends an encrypted body in the caller's write transaction.
func InsertMemoryRevision(ctx context.Context, tx *sql.Tx, row EncryptedMemoryRevision) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO memories(project,task_id,scope,owner,key,version,body,body_size,author,created)
		VALUES(?,?,?,?,?,?,?,?,?,?)`, row.Project, row.TaskID, row.Scope, row.Owner, row.Key, row.Version,
		row.Ciphertext, row.Size, row.Author, row.Created.UnixMilli())
	return err
}

// WriteMemoryTombstone retires the accepted version without removing its history.
func WriteMemoryTombstone(ctx context.Context, tx *sql.Tx, ref storage.MemoryRef, version int, actor string, now int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO memory_tombstones(project,task_id,scope,owner,key,through_version,deleted_by,deleted_at)
		VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(project,task_id,scope,owner,key) DO UPDATE SET
		through_version=excluded.through_version,deleted_by=excluded.deleted_by,deleted_at=excluded.deleted_at`,
		ref.Project, ref.TaskID, ref.Scope, ref.Owner, ref.Key, version, actor, now)
	return err
}

type LegacyMemoryRevision struct {
	Ref   storage.MemoryRef
	RowID int64
	Body  string
}

func ListLegacyMemoryRevisions(ctx context.Context, tx *sql.Tx, limit int) ([]LegacyMemoryRevision, error) {
	rows, err := tx.QueryContext(ctx, `SELECT rowid,project,task_id,scope,owner,key,version,body
		FROM memories WHERE body_size=-1 ORDER BY rowid LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []LegacyMemoryRevision
	for rows.Next() {
		var row LegacyMemoryRevision
		if err := rows.Scan(&row.RowID, &row.Ref.Project, &row.Ref.TaskID, &row.Ref.Scope, &row.Ref.Owner, &row.Ref.Key,
			&row.Ref.Version, &row.Body); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func ProtectMemoryRevision(ctx context.Context, tx *sql.Tx, rowID int64, ciphertext []byte, size int) error {
	_, err := tx.ExecContext(ctx, `UPDATE memories SET body=?,body_size=? WHERE rowid=?`, ciphertext, size, rowID)
	return err
}
