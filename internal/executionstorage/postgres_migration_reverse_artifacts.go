// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"hash"

	"agentflow/internal/runstore"
)

func checkPostgresReverseDetachedRows(ctx context.Context, tx *sql.Tx) error {
	var detached bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (
		(SELECT run_id FROM mantis_execution.run_events UNION ALL SELECT run_id FROM mantis_execution.run_logs
		UNION ALL SELECT run_id FROM mantis_execution.run_telemetry UNION ALL SELECT run_id FROM mantis_execution.run_artifacts
		UNION ALL SELECT run_id FROM mantis_execution.run_artifact_blobs) EXCEPT SELECT id FROM mantis_execution.runs)
		OR EXISTS (SELECT 1 FROM mantis_execution.project_members m
			LEFT JOIN mantis_execution.users u ON u.id = m.user_id LEFT JOIN mantis_execution.projects p ON p.id = m.project_id
			WHERE u.id IS NULL OR COALESCE(u.login_name,'') = '' OR p.id IS NULL)
		OR EXISTS (SELECT 1 FROM mantis_execution.projects p LEFT JOIN mantis_execution.users u ON u.id = p.owner_user_id
			WHERE COALESCE(p.owner_user_id,0) <> 0 AND (u.id IS NULL OR COALESCE(u.login_name,'') = ''))`).Scan(&detached)
	if err != nil {
		return postgresMigrationStageError("verify PostgreSQL reverse dependent rows", err)
	}
	if detached {
		return errors.New("PostgreSQL reverse source has orphaned history or account anchors")
	}
	return nil
}

func verifyPostgresReverseArtifactBytes(ctx context.Context, tx *sql.Tx) error {
	var invalid bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM mantis_execution.run_artifacts a LEFT JOIN mantis_execution.run_artifact_blobs b
			ON b.run_id = a.run_id AND b.id = a.blob_id
		WHERE COALESCE(a.size_bytes,0) < 0 OR (
			COALESCE(a.blob_id,'') <> '' AND (b.id IS NULL OR COALESCE(a.content,'') <> ''
				OR COALESCE(a.size_bytes,0) NOT IN (0,b.size) OR COALESCE(a.sha256,'') NOT IN ('',b.digest)))
		OR (COALESCE(a.blob_id,'') = '' AND (
			COALESCE(a.size_bytes,0) NOT IN (0,octet_length(COALESCE(a.content,'')))
			OR (COALESCE(a.sha256,'') <> '' AND a.sha256 <> encode(sha256(convert_to(COALESCE(a.content,''),'UTF8')),'hex')))))
		OR EXISTS (SELECT 1 FROM mantis_execution.run_artifact_blobs b WHERE NOT EXISTS
			(SELECT 1 FROM mantis_execution.run_artifacts a WHERE a.run_id = b.run_id AND a.blob_id = b.id))
		OR EXISTS (SELECT 1 FROM mantis_execution.run_artifact_blob_chunks c WHERE NOT EXISTS
			(SELECT 1 FROM mantis_execution.run_artifact_blobs b WHERE b.run_id = c.run_id AND b.id = c.blob_id))`).Scan(&invalid)
	if err != nil {
		return postgresMigrationStageError("verify PostgreSQL reverse artifact references", err)
	}
	if invalid {
		return errors.New("PostgreSQL reverse source has unresolved or inconsistent artifact metadata")
	}
	rows, err := tx.QueryContext(ctx, `SELECT b.run_id, b.id, b.size, b.digest, c.sequence, c.data
		FROM mantis_execution.run_artifact_blobs b LEFT JOIN mantis_execution.run_artifact_blob_chunks c
			ON c.run_id = b.run_id AND c.blob_id = b.id
		ORDER BY b.run_id COLLATE "C", b.id COLLATE "C", c.sequence`)
	if err != nil {
		return postgresMigrationStageError("read PostgreSQL reverse artifact bytes", err)
	}
	defer rows.Close()
	var current reverseArtifactVerifier
	for rows.Next() {
		var run, id, checksum string
		var size int64
		var sequence sql.NullInt64
		var body []byte
		if err := rows.Scan(&run, &id, &size, &checksum, &sequence, &body); err != nil {
			return postgresMigrationStageError("decode PostgreSQL reverse artifact bytes", err)
		}
		if current.run != run || current.id != id || current.digest == nil {
			if err := current.finish(); err != nil {
				return err
			}
			current = reverseArtifactVerifier{run: run, id: id, size: size, checksum: checksum, digest: sha256.New()}
		}
		if !sequence.Valid && size == 0 && len(body) == 0 {
			continue
		}
		if !sequence.Valid || sequence.Int64 != current.sequence || current.size <= current.read ||
			int64(len(body)) != min(int64(runstore.ArtifactChunkBytes), current.size-current.read) {
			return errors.New("PostgreSQL reverse artifact chunk sequence or size is inconsistent")
		}
		current.sequence++
		current.read += int64(len(body))
		_, _ = current.digest.Write(body)
	}
	if err := rows.Err(); err != nil {
		return postgresMigrationStageError("stream PostgreSQL reverse artifact bytes", err)
	}
	return current.finish()
}

type reverseArtifactVerifier struct {
	run, id, checksum    string
	size, read, sequence int64
	digest               hash.Hash
}

func (item reverseArtifactVerifier) finish() error {
	if item.digest != nil && (item.read != item.size || item.checksum != hex.EncodeToString(item.digest.Sum(nil))) {
		return errors.New("PostgreSQL reverse artifact bytes disagree with the original checksum")
	}
	return nil
}
