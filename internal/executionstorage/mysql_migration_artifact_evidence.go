// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

type MySQLMigrationArtifact struct {
	ID        string `json:"id"`
	NodeID    string `json:"nodeId"`
	Attempt   int    `json:"attempt"`
	BlobID    string `json:"blobId,omitempty"`
	Source    string `json:"source"`
	SizeBytes int64  `json:"sizeBytes"`
	SHA256    string `json:"sha256"`
}

type mysqlMigrationArtifactReference struct {
	artifact     MySQLMigrationArtifact
	storedSize   sql.NullInt64
	storedDigest string
}

func readMySQLMigrationArtifacts(ctx context.Context, tx *sql.Tx, runID string) ([]MySQLMigrationArtifact, error) {
	references, err := readMySQLMigrationArtifactReferences(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	artifacts := make([]MySQLMigrationArtifact, 0, len(references))
	for _, reference := range references {
		artifact := reference.artifact
		if artifact.BlobID != "" {
			artifact.SizeBytes, artifact.SHA256, err = verifyMySQLMigrationArtifactBlob(ctx, tx, runID, artifact.BlobID)
			if err != nil {
				return nil, fmt.Errorf("verify MySQL artifact %q blob: %w", artifact.ID, err)
			}
			artifact.Source = "run_artifact_blob_chunks.data"
		} else {
			artifact.Source = "run_artifacts.content"
		}
		// Older rows can omit denormalized size/digest. The inline read path
		// uses the text bytes, and the blob path uses the per-run manifest.
		if !mysqlDispatchAuditFingerprint.MatchString(artifact.SHA256) || artifact.SizeBytes < 0 ||
			(reference.storedSize.Valid && reference.storedSize.Int64 != 0 && reference.storedSize.Int64 != artifact.SizeBytes) ||
			(reference.storedDigest != "" && reference.storedDigest != artifact.SHA256) {
			return nil, fmt.Errorf("MySQL artifact %q stored metadata conflicts with its content", artifact.ID)
		}
		artifacts = append(artifacts, artifact)
	}
	return artifacts, nil
}

func readMySQLMigrationArtifactReferences(ctx context.Context, tx *sql.Tx, runID string) ([]mysqlMigrationArtifactReference, error) {
	// Inline text is served as UTF-8. Hash it in MySQL so legacy inline body
	// bytes, including empty text and SQL NULL, never cross this query.
	rows, err := tx.QueryContext(ctx, `SELECT id, run_id, COALESCE(node_id, ''), COALESCE(attempt, 0),
		COALESCE(blob_id, ''), size_bytes, COALESCE(sha256, ''),
		CASE WHEN COALESCE(blob_id, '') = '' THEN OCTET_LENGTH(CONVERT(COALESCE(content, '') USING utf8mb4)) ELSE 0 END,
		CASE WHEN COALESCE(blob_id, '') = '' THEN SHA2(CONVERT(COALESCE(content, '') USING utf8mb4), 256) ELSE '' END
		FROM run_artifacts WHERE run_id = ? ORDER BY CAST(id AS BINARY)`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	references := make([]mysqlMigrationArtifactReference, 0)
	for rows.Next() {
		var reference mysqlMigrationArtifactReference
		var storedRunID string
		artifact := &reference.artifact
		if err := rows.Scan(&artifact.ID, &storedRunID, &artifact.NodeID, &artifact.Attempt, &artifact.BlobID,
			&reference.storedSize, &reference.storedDigest, &artifact.SizeBytes, &artifact.SHA256); err != nil {
			return nil, err
		}
		if storedRunID != runID || artifact.ID == "" || strings.TrimSpace(artifact.ID) != artifact.ID ||
			strings.TrimSpace(artifact.BlobID) != artifact.BlobID || artifact.Attempt < 0 {
			return nil, errors.New("invalid or out-of-scope MySQL artifact reference")
		}
		references = append(references, reference)
	}
	return references, rows.Err()
}

func verifyMySQLMigrationArtifactBlob(ctx context.Context, tx *sql.Tx, runID, blobID string) (int64, string, error) {
	return walkMySQLMigrationArtifactBlob(ctx, tx, runID, blobID, nil)
}

func walkMySQLMigrationArtifactBlob(ctx context.Context, tx *sql.Tx, runID, blobID string, visit func(int64, []byte) error) (int64, string, error) {
	var storedRunID, storedBlobID, digest string
	var size int64
	err := tx.QueryRowContext(ctx, `SELECT run_id, id, size, digest FROM run_artifact_blobs WHERE run_id = ? AND id = ?`, runID, blobID).
		Scan(&storedRunID, &storedBlobID, &size, &digest)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", errors.New("referenced MySQL artifact blob manifest is missing")
	}
	if err != nil {
		return 0, "", err
	}
	if storedRunID != runID || storedBlobID != blobID || size < 0 || size > domain.MaxSOPArtifactBytes || !mysqlDispatchAuditFingerprint.MatchString(digest) {
		return 0, "", errors.New("invalid or out-of-scope MySQL artifact blob manifest")
	}
	// Constrain even malformed chunk rows before they cross the wire. RawBytes
	// is consumed before Next and there is no assembled copy of the file.
	rows, err := tx.QueryContext(ctx, `SELECT run_id, blob_id, sequence,
		CASE WHEN OCTET_LENGTH(data) <= ? THEN data END FROM run_artifact_blob_chunks
		WHERE run_id = ? AND blob_id = ? ORDER BY sequence`, runstore.ArtifactChunkBytes, runID, blobID)
	if err != nil {
		return 0, "", err
	}
	defer rows.Close()
	hash := sha256.New()
	var received, nextSequence int64
	for rows.Next() {
		var sequence int64
		var data sql.RawBytes
		if err := rows.Scan(&storedRunID, &storedBlobID, &sequence, &data); err != nil {
			return 0, "", err
		}
		expected := min(runstore.ArtifactChunkBytes, size-received)
		if storedRunID != runID || storedBlobID != blobID || sequence != nextSequence || expected <= 0 || int64(len(data)) != expected {
			return 0, "", errors.New("MySQL artifact blob has inconsistent chunk scope, sequence, or size")
		}
		_, _ = hash.Write(data)
		if visit != nil {
			if err := visit(sequence, data); err != nil {
				return 0, "", err
			}
		}
		received += expected
		nextSequence++
	}
	if err := rows.Err(); err != nil {
		return 0, "", err
	}
	if received != size || hex.EncodeToString(hash.Sum(nil)) != digest {
		return 0, "", errors.New("MySQL artifact blob content does not match its manifest size and digest")
	}
	return size, digest, nil
}
