// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"

	"mantis.local/mantis/hub/storage"
)

type GraphObject struct {
	Digest string
	Bytes  int64
}

type GraphProtectionRecord struct {
	Ref    storage.RepositoryRef
	Digest string
	Size   int64
	Object GraphObject
}

func ReadGraphObject(ctx context.Context, q rowReader, repository, digest string) (GraphObject, error) {
	var object GraphObject
	err := q.QueryRowContext(ctx, `SELECT object_sha256,object_bytes FROM repository_graph_objects
		WHERE repository_id=? AND content_sha256=?`, repository, digest).Scan(&object.Digest, &object.Bytes)
	return object, err
}

func PutGraphObject(ctx context.Context, tx *sql.Tx, repository, digest string, object GraphObject, legacy bool) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO repository_graph_objects
		(repository_id,content_sha256,object_sha256,object_bytes,legacy_cleanup_required) VALUES(?,?,?,?,?)
		ON CONFLICT(repository_id,content_sha256) DO UPDATE SET object_sha256=excluded.object_sha256,object_bytes=excluded.object_bytes`,
		repository, digest, object.Digest, object.Bytes, legacy)
	return err
}

func GraphProtectionPending(ctx context.Context, db rowReader) (bool, error) {
	var pending bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM repository_graph_snapshots s
		WHERE NOT EXISTS(SELECT 1 FROM repository_graph_objects o WHERE o.repository_id=s.repository_id AND o.content_sha256=s.content_sha256))
		OR EXISTS(SELECT 1 FROM repository_graph_objects WHERE legacy_cleanup_required=1)`).Scan(&pending)
	return pending, err
}

func FindLegacyGraphCleanup(ctx context.Context, tx *sql.Tx) (GraphProtectionRecord, error) {
	var row GraphProtectionRecord
	err := tx.QueryRowContext(ctx, `SELECT b.project,o.repository_id,o.content_sha256,s.content_bytes,o.object_sha256,o.object_bytes
		FROM repository_graph_objects o JOIN repository_bindings b ON b.id=o.repository_id
		JOIN repository_graph_snapshots s ON s.repository_id=o.repository_id AND s.content_sha256=o.content_sha256
		WHERE o.legacy_cleanup_required=1 ORDER BY o.repository_id,o.content_sha256 LIMIT 1`).
		Scan(&row.Ref.Project, &row.Ref.RepositoryID, &row.Digest, &row.Size, &row.Object.Digest, &row.Object.Bytes)
	return row, err
}

func FindUnprotectedGraph(ctx context.Context, tx *sql.Tx) (GraphProtectionRecord, error) {
	var row GraphProtectionRecord
	err := tx.QueryRowContext(ctx, `SELECT b.project,s.repository_id,s.content_sha256,s.content_bytes
		FROM repository_graph_snapshots s JOIN repository_bindings b ON b.id=s.repository_id
		WHERE NOT EXISTS(SELECT 1 FROM repository_graph_objects o WHERE o.repository_id=s.repository_id AND o.content_sha256=s.content_sha256)
		ORDER BY s.repository_id,s.content_sha256 LIMIT 1`).Scan(&row.Ref.Project, &row.Ref.RepositoryID, &row.Digest, &row.Size)
	return row, err
}

func ClearLegacyGraphCleanup(ctx context.Context, tx *sql.Tx, repository, digest string) error {
	_, err := tx.ExecContext(ctx, `UPDATE repository_graph_objects SET legacy_cleanup_required=0 WHERE repository_id=? AND content_sha256=?`, repository, digest)
	return err
}

func GraphObjectReferenced(ctx context.Context, tx *sql.Tx, repository, digest string) (bool, error) {
	var active bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM repository_graph_objects
		WHERE repository_id=? AND object_sha256=?)`, repository, digest).Scan(&active)
	return active, err
}

type BackupGraphObject struct {
	Repository string
	GraphObject
}

// ListBackupGraphObjects reads the schema-specific physical references from an immutable backup image.
func ListBackupGraphObjects(ctx context.Context, db *sql.DB, encrypted bool) ([]BackupGraphObject, error) {
	query := `SELECT DISTINCT repository_id,content_sha256,content_bytes FROM repository_graph_snapshots
		ORDER BY repository_id,content_sha256`
	if encrypted {
		query = `SELECT DISTINCT s.repository_id,COALESCE(o.object_sha256,''),COALESCE(o.object_bytes,0)
			FROM repository_graph_snapshots s LEFT JOIN repository_graph_objects o
			ON o.repository_id=s.repository_id AND o.content_sha256=s.content_sha256 ORDER BY 1,2`
	}
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []BackupGraphObject
	for rows.Next() {
		var row BackupGraphObject
		if err := rows.Scan(&row.Repository, &row.Digest, &row.Bytes); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}
