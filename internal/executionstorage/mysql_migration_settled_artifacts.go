// SPDX-License-Identifier: GPL-3.0-only
package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
)

type MySQLMigrationRootArtifact struct {
	Verified      MySQLMigrationArtifact `json:"-"`
	NodeID        sql.NullString         `json:"-"`
	Attempt       sql.NullInt64          `json:"-"`
	BlobID        sql.NullString         `json:"-"`
	Name          sql.NullString         `json:"-"`
	Path          sql.NullString         `json:"-"`
	MediaType     sql.NullString         `json:"-"`
	RepositoryDir sql.NullString         `json:"-"`
	StoredSize    sql.NullInt64          `json:"-"`
	StoredSHA256  sql.NullString         `json:"-"`
	InlineSQLNull bool                   `json:"-"`
	CreatedAt     sql.NullTime           `json:"-"`
	inlineBytes   int64
}

func readMySQLMigrationRootArtifacts(ctx context.Context, tx *sql.Tx, runID string) ([]MySQLMigrationRootArtifact, map[string]MySQLMigrationArtifact, error) {
	verified, err := readMySQLMigrationArtifacts(ctx, tx, runID)
	if err != nil {
		return nil, nil, fmt.Errorf("verify MySQL settled root artifacts: %w", err)
	}
	proofs := make(map[string]MySQLMigrationArtifact, len(verified))
	for _, artifact := range verified {
		proofs[artifact.ID] = artifact
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, run_id, node_id, attempt, blob_id, name, path, media_type, repository_dir, size_bytes, sha256,
		content IS NULL, COALESCE(OCTET_LENGTH(content), 0), created_at, CASE WHEN COALESCE(blob_id, '') = ''
		THEN COALESCE(LOCATE(X'00', CAST(CONVERT(content USING utf8mb4) AS BINARY)), 0) > 0 ELSE FALSE END
		FROM run_artifacts WHERE run_id = ? ORDER BY CAST(id AS BINARY)`, runID)
	if err != nil {
		return nil, nil, fmt.Errorf("read MySQL settled root artifact headers: %w", err)
	}
	defer rows.Close()
	artifacts := make([]MySQLMigrationRootArtifact, 0, len(verified))
	for rows.Next() {
		var artifact MySQLMigrationRootArtifact
		var id, storedRunID string
		var inlineContainsNUL bool
		if err := rows.Scan(&id, &storedRunID, &artifact.NodeID, &artifact.Attempt, &artifact.BlobID, &artifact.Name, &artifact.Path,
			&artifact.MediaType, &artifact.RepositoryDir, &artifact.StoredSize, &artifact.StoredSHA256, &artifact.InlineSQLNull,
			&artifact.inlineBytes, &artifact.CreatedAt, &inlineContainsNUL); err != nil {
			return nil, nil, err
		}
		proof, ok := proofs[id]
		if !ok || storedRunID != runID || artifact.NodeID.String != proof.NodeID || artifact.Attempt.Int64 != int64(proof.Attempt) ||
			artifact.BlobID.String != proof.BlobID || (artifact.CreatedAt.Valid && artifact.CreatedAt.Time.IsZero()) {
			return nil, nil, errors.New("MySQL settled root artifact identity or timestamp conflicts with its evidence")
		}
		if inlineContainsNUL {
			return nil, nil, errors.New("run_artifacts.content contains text incompatible with PostgreSQL UTF-8")
		}
		for _, field := range []struct{ name, value string }{
			{"run_artifacts.id", id}, {"run_artifacts.node_id", proof.NodeID}, {"run_artifacts.name", artifact.Name.String},
			{"run_artifacts.path", artifact.Path.String}, {"run_artifacts.media_type", artifact.MediaType.String},
			{"run_artifacts.repository_dir", artifact.RepositoryDir.String}, {"run_artifacts.blob_id", proof.BlobID},
		} {
			if err := checkMySQLMigrationText(field.name, field.value); err != nil {
				return nil, nil, err
			}
		}
		artifact.Verified = proof
		artifacts = append(artifacts, artifact)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if len(artifacts) != len(proofs) {
		return nil, nil, errors.New("MySQL settled root artifact headers do not match their evidence")
	}
	return artifacts, proofs, nil
}

// WalkArtifactBody passes exact bytes from the original verified artifact to a
// consumer inside WithMySQLSettledMigrationRoot. Empty artifacts have no chunks.
// The callback must consume each chunk before it returns and may not reenter
// the same source transaction. A callback error aborts the walk.
func (root *MySQLSettledMigrationRoot) WalkArtifactBody(ctx context.Context, artifactID string, visit func(int64, []byte) error) error {
	proof, ok := root.artifactProofs[artifactID]
	if !ok || root.tx == nil || visit == nil {
		return errors.New("an exact verified artifact and active MySQL source callback are required")
	}
	if proof.BlobID != "" {
		size, digest, err := walkMySQLMigrationArtifactBlob(ctx, root.tx, root.sourceRunID, proof.BlobID, visit)
		if err != nil {
			return err
		}
		if size != proof.SizeBytes || digest != proof.SHA256 {
			return errors.New("MySQL settled root blob does not match its verified artifact")
		}
		return nil
	}
	// Inline text has a MySQL MEDIUMTEXT column bound. Convert to the same
	// bytes verified by the source evidence and preserve a zero-length body.
	var storedRunID, storedID string
	var content []byte
	err := root.tx.QueryRowContext(ctx, `SELECT run_id, id, CAST(CONVERT(COALESCE(content, '') USING utf8mb4) AS BINARY)
		FROM run_artifacts WHERE run_id = ? AND id = ? AND COALESCE(blob_id, '') = ''`, root.sourceRunID, proof.ID).
		Scan(&storedRunID, &storedID, &content)
	if err != nil {
		return err
	}
	if err := checkMySQLMigrationText("run_artifacts.content", string(content)); err != nil {
		return err
	}
	digest := sha256.Sum256(content)
	if storedRunID != root.sourceRunID || storedID != proof.ID || int64(len(content)) != proof.SizeBytes || hex.EncodeToString(digest[:]) != proof.SHA256 {
		return errors.New("MySQL settled root inline body does not match its verified artifact")
	}
	if len(content) != 0 {
		return visit(0, content)
	}
	return nil
}
