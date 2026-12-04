// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"time"

	"mantis.local/mantis/hub/storage"
)

func ListMemoryFileConflicts(ctx context.Context, tx *sql.Tx, project, machine, after string) (storage.RuntimeMemoryFileConflicts, error) {
	const pageSize = 100
	rows, err := tx.QueryContext(ctx, `SELECT id,machine,logical_path,base_version,observed_version,created_at
		FROM memory_file_sync_conflicts WHERE project=? AND id>? AND resolution='' AND (?='' OR machine=?) ORDER BY id LIMIT ?`,
		project, after, machine, machine, pageSize+1)
	if err != nil {
		return storage.RuntimeMemoryFileConflicts{}, err
	}
	defer func() { _ = rows.Close() }()
	out := storage.RuntimeMemoryFileConflicts{Items: []storage.RuntimeMemoryFileConflict{}}
	for rows.Next() {
		if len(out.Items) == pageSize {
			out.NextAfterID = out.Items[pageSize-1].ID
			break
		}
		item := storage.RuntimeMemoryFileConflict{MemoryFileRef: storage.MemoryFileRef{Project: project}}
		var created int64
		if err := rows.Scan(&item.ID, &item.Machine, &item.LogicalPath, &item.BaseVersion, &item.ObservedVersion, &created); err != nil {
			return out, err
		}
		item.CreatedAt = time.UnixMilli(created).UTC()
		out.Items = append(out.Items, item)
	}
	return out, rows.Err()
}

func ReadMemoryFileConflict(ctx context.Context, tx *sql.Tx, project, id string) (storage.RuntimeMemoryFileConflict, []byte, error) {
	row := storage.RuntimeMemoryFileConflict{MemoryFileRef: storage.MemoryFileRef{Project: project}, ID: id}
	var created int64
	var resolved sql.NullInt64
	var ciphertext []byte
	err := tx.QueryRowContext(ctx, `SELECT machine,logical_path,base_version,observed_version,incoming_body,incoming_digest,
		created_at,created_by,resolution,COALESCE(resolved_version,0),COALESCE(resolved_by,''),resolved_at
		FROM memory_file_sync_conflicts WHERE project=? AND id=?`, project, id).
		Scan(&row.Machine, &row.LogicalPath, &row.BaseVersion, &row.ObservedVersion, &ciphertext, &row.IncomingDigest,
			&created, &row.CreatedBy, &row.Resolution, &row.ResolvedVersion, &row.ResolvedBy, &resolved)
	if err != nil {
		return row, nil, err
	}
	row.CreatedAt = time.UnixMilli(created).UTC()
	if resolved.Valid {
		at := time.UnixMilli(resolved.Int64).UTC()
		row.ResolvedAt = &at
	}
	return row, ciphertext, nil
}

func InsertMemoryFileConflict(ctx context.Context, tx *sql.Tx, row storage.RuntimeMemoryFileConflict, ciphertext []byte) (bool, error) {
	inserted, err := tx.ExecContext(ctx, `INSERT INTO memory_file_sync_conflicts
		(project,id,machine,logical_path,base_version,observed_version,incoming_body,incoming_protected,incoming_digest,created_at,created_by)
		VALUES(?,?,?,?,?,?,?,1,?,?,?) ON CONFLICT(project,id) DO NOTHING`, row.Project, row.ID, row.Machine, row.LogicalPath,
		row.BaseVersion, row.ObservedVersion, ciphertext, row.IncomingDigest, row.CreatedAt.UnixMilli(), row.CreatedBy)
	if err != nil {
		return false, err
	}
	count, err := inserted.RowsAffected()
	return count != 0, err
}

func ResolveMemoryFileConflict(ctx context.Context, tx *sql.Tx, project, id, resolution, reviewer string, version int, now int64) error {
	_, err := tx.ExecContext(ctx, `UPDATE memory_file_sync_conflicts SET resolution=?,resolved_version=?,resolved_at=?,resolved_by=?
		WHERE project=? AND id=?`, resolution, version, now, reviewer, project, id)
	return err
}

func ReadLegacyMemoryFileConflict(ctx context.Context, tx *sql.Tx) (storage.RuntimeMemoryFileConflict, error) {
	var row storage.RuntimeMemoryFileConflict
	err := tx.QueryRowContext(ctx, `SELECT project,id,machine,logical_path,base_version,observed_version,incoming_body,incoming_digest
		FROM memory_file_sync_conflicts WHERE incoming_protected=0 ORDER BY rowid LIMIT 1`).
		Scan(&row.Project, &row.ID, &row.Machine, &row.LogicalPath, &row.BaseVersion, &row.ObservedVersion, &row.Incoming, &row.IncomingDigest)
	return row, err
}

func ProtectMemoryFileCandidate(ctx context.Context, tx *sql.Tx, project, id string, ciphertext []byte) error {
	_, err := tx.ExecContext(ctx, `UPDATE memory_file_sync_conflicts SET incoming_body=?,incoming_protected=1 WHERE project=? AND id=?`,
		ciphertext, project, id)
	return err
}
