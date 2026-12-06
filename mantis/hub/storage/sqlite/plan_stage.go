// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
)

type PlanStageRecord struct {
	Version   int64
	Manifest  []byte
	PreviewID string
}

func InsertPlanStage(ctx context.Context, tx *sql.Tx, ref storage.PlanStageRef, version int64, manifest []byte) (bool, error) {
	result, err := tx.ExecContext(ctx, `INSERT INTO bundle_stages(id,project,change_key,expected_version,manifest)
		VALUES(?,?,?,?,?) ON CONFLICT(id) DO NOTHING`, ref.StageID, ref.Project, ref.Change, version, string(manifest))
	if err != nil {
		return false, err
	}
	inserted, err := result.RowsAffected()
	return inserted != 0, err
}

func ReadPlanStage(ctx context.Context, tx *sql.Tx, ref storage.PlanStageRef) (PlanStageRecord, error) {
	var out PlanStageRecord
	err := tx.QueryRowContext(ctx, `SELECT expected_version,manifest,coalesce(preview_id,'') FROM bundle_stages
		WHERE id=? AND project=? AND change_key=?`, ref.StageID, ref.Project, ref.Change).
		Scan(&out.Version, &out.Manifest, &out.PreviewID)
	return out, err
}

func InsertPlanStageFile(ctx context.Context, tx *sql.Tx, stageID, path string, ciphertext []byte) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO bundle_stage_files(stage_id,path,content,content_protected) VALUES(?,?,?,1)
		ON CONFLICT(stage_id,path) DO NOTHING`, stageID, path, ciphertext)
	return err
}

// ReadPlanStageFile gets the protected bytes of a single declared upload.
func ReadPlanStageFile(ctx context.Context, tx *sql.Tx, stageID, path string) ([]byte, error) {
	var content []byte
	err := tx.QueryRowContext(ctx, `SELECT content FROM bundle_stage_files WHERE stage_id=? AND path=?`, stageID, path).Scan(&content)
	return content, err
}

// FinishPlanStage links the shared preview and retires the staged copies together.
func FinishPlanStage(ctx context.Context, tx *sql.Tx, stageID, previewID string) error {
	if _, err := tx.ExecContext(ctx, "UPDATE bundle_stages SET preview_id=? WHERE id=?", previewID, stageID); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, "DELETE FROM bundle_stage_files WHERE stage_id=?", stageID)
	return err
}

// VisitPlanStageFiles lets the caller verify each file without buffering a second full bundle.
func VisitPlanStageFiles(ctx context.Context, tx *sql.Tx, stageID string, visit func(string, []byte) error) error {
	rows, err := tx.QueryContext(ctx, "SELECT path,content FROM bundle_stage_files WHERE stage_id=?", stageID)
	if err != nil {
		return err
	}
	for rows.Next() {
		var path string
		var ciphertext []byte
		if err := rows.Scan(&path, &ciphertext); err != nil {
			return errors.Join(err, rows.Close())
		}
		if err := visit(path, ciphertext); err != nil {
			return errors.Join(err, rows.Close())
		}
	}
	return rows.Err()
}
