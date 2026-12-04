// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"fmt"

	"mantis.local/mantis/hub/storage"
)

func SetMemoryFilePin(ctx context.Context, tx *sql.Tx, ref storage.MemoryRef, pinned bool) error {
	if !pinned {
		_, err := tx.ExecContext(ctx, `DELETE FROM memory_file_retention_pins WHERE project=? AND key=? AND version=?`, ref.Project, ref.Key, ref.Version)
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO memory_file_retention_pins(project,key,version) VALUES(?,?,?)
		ON CONFLICT DO NOTHING`, ref.Project, ref.Key, ref.Version)
	return err
}

// ListExpiredMemoryFileVersions excludes live, pinned and conflict-referenced revisions.
func ListExpiredMemoryFileVersions(ctx context.Context, tx *sql.Tx, in storage.MemoryFileRetentionInput, cutoff int64) ([]int64, error) {
	rows, err := tx.QueryContext(ctx, `WITH ranked AS (SELECT rowid,key,version,created,
		ROW_NUMBER() OVER (PARTITION BY key ORDER BY version DESC) AS rank
		FROM memories WHERE project=? AND scope='file')
		SELECT r.rowid FROM ranked r WHERE r.rank>? AND r.created<?
		AND NOT EXISTS(SELECT 1 FROM memory_file_retention_pins p WHERE p.project=? AND p.key=r.key AND p.version=r.version)
		AND NOT EXISTS(SELECT 1 FROM memory_tombstones t WHERE t.project=? AND t.scope='file' AND t.key=r.key AND t.through_version=r.version)
		AND NOT EXISTS(SELECT 1 FROM memory_file_sync_conflicts c WHERE c.project=? AND c.machine||'/'||c.logical_path=r.key
			AND r.version IN (c.base_version,c.observed_version,c.resolved_version))
		ORDER BY r.created,r.key,r.version LIMIT ?`, in.Project, in.FileKeepVersions, cutoff, in.Project, in.Project, in.Project, in.Limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var result []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		result = append(result, id)
	}
	return result, rows.Err()
}

func DeleteMemoryFileVersions(ctx context.Context, tx *sql.Tx, project string, versions []int64) error {
	for _, id := range versions {
		deleted, err := tx.ExecContext(ctx, `DELETE FROM memories WHERE project=? AND scope='file' AND rowid=?`, project, id)
		if err != nil {
			return err
		}
		count, err := deleted.RowsAffected()
		if err != nil {
			return err
		}
		if count != 1 {
			return fmt.Errorf("retention expected to delete one memory file version for row %d, deleted %d", id, count)
		}
	}
	return nil
}
