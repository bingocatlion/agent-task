// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

const protectedPlanConflictsVersion = 54

type PlanImportConflictRecord struct {
	storage.PlanImportConflict
	Ciphertext []byte
}

func RecordPlanImportConflict(ctx context.Context, tx *sql.Tx, project, change string, item storage.PlanImportConflict, ciphertext []byte) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO bundle_import_conflicts(id,project,change_key,phase,source_id,code,message,message_ciphertext,last_seen)
		VALUES(?,?,?,?,?,?,'',?,?) ON CONFLICT(id) DO UPDATE SET last_seen=excluded.last_seen,reviewed_at=NULL,reviewed_by=NULL`,
		item.ID, project, change, item.Phase, item.SourceID, item.Code, ciphertext, item.LastSeen.UnixMilli())
	return err
}

func ListPlanImportConflicts(ctx context.Context, tx *sql.Tx, scope storage.PlanImportHistoryInput) ([]PlanImportConflictRecord, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,phase,source_id,code,message,last_seen,message_ciphertext FROM bundle_import_conflicts
		WHERE project=? AND change_key=? AND reviewed_at IS NULL ORDER BY last_seen DESC,id DESC LIMIT 100`, scope.Project, scope.Change)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []PlanImportConflictRecord{}
	for rows.Next() {
		var item PlanImportConflictRecord
		var seen int64
		if err := rows.Scan(&item.ID, &item.Phase, &item.SourceID, &item.Code, &item.Message, &seen, &item.Ciphertext); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		item.LastSeen = time.UnixMilli(seen).UTC()
		out = append(out, item)
	}
	return out, rows.Err()
}

func ReviewPlanImportConflict(ctx context.Context, tx *sql.Tx, in storage.ReviewPlanImportConflictInput, actor string, now int64) (bool, error) {
	const scope = ` WHERE project=? AND change_key=? AND id=?`
	var pending bool
	if err := tx.QueryRowContext(ctx, `SELECT reviewed_at IS NULL FROM bundle_import_conflicts`+scope,
		in.Project, in.Change, in.ID).Scan(&pending); err != nil {
		return false, err
	}
	_, err := tx.ExecContext(ctx, `UPDATE bundle_import_conflicts SET reviewed_at=coalesce(reviewed_at,?),
		reviewed_by=coalesce(reviewed_by,?)`+scope, now, actor, in.Project, in.Change, in.ID)
	return pending, err
}
