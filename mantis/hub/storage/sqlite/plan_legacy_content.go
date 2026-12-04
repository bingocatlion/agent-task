// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
)

// LegacyPlanContent is the next unprotected row selected for the startup migration.
type LegacyPlanContent struct {
	ID, Project, Path string
	Body              []byte
}

func ReadLegacyPlanPreview(ctx context.Context, tx *sql.Tx) (LegacyPlanContent, error) {
	var out LegacyPlanContent
	err := tx.QueryRowContext(ctx, `SELECT id,project,change_key,payload FROM bundle_imports
		WHERE payload_protected=0 ORDER BY rowid LIMIT 1`).Scan(&out.ID, &out.Project, &out.Path, &out.Body)
	return out, err
}

func ProtectLegacyPlanPreview(ctx context.Context, tx *sql.Tx, id, repository, sourceCommit string, ciphertext []byte) error {
	_, err := tx.ExecContext(ctx, `UPDATE bundle_imports SET payload=?,payload_protected=1,repository_id=?,source_commit=? WHERE id=?`,
		ciphertext, repository, sourceCommit, id)
	return err
}

func ReadLegacyStageFile(ctx context.Context, tx *sql.Tx) (LegacyPlanContent, error) {
	var out LegacyPlanContent
	err := tx.QueryRowContext(ctx, `SELECT f.stage_id,s.project,f.path,f.content FROM bundle_stage_files f
		JOIN bundle_stages s ON s.id=f.stage_id WHERE f.content_protected=0 ORDER BY f.rowid LIMIT 1`).
		Scan(&out.ID, &out.Project, &out.Path, &out.Body)
	return out, err
}

func ProtectLegacyStageFile(ctx context.Context, tx *sql.Tx, id, path string, ciphertext []byte) error {
	_, err := tx.ExecContext(ctx, "UPDATE bundle_stage_files SET content=?,content_protected=1 WHERE stage_id=? AND path=?",
		ciphertext, id, path)
	return err
}
