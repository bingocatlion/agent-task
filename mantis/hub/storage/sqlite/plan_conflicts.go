// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

func RecordPlanImportConflict(ctx context.Context, db *sql.DB, project, change string, item storage.PlanImportConflict) error {
	_, err := db.ExecContext(ctx, `INSERT INTO bundle_import_conflicts(id,project,change_key,phase,source_id,code,message,last_seen)
		VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET last_seen=excluded.last_seen,reviewed_at=NULL,reviewed_by=NULL`,
		item.ID, project, change, item.Phase, item.SourceID, item.Code, item.Message, item.LastSeen.UnixMilli())
	return err
}

func ListPlanImportConflicts(ctx context.Context, db *sql.DB, scope storage.PlanImportHistoryInput) ([]storage.PlanImportConflict, error) {
	rows, err := db.QueryContext(ctx, `SELECT id,phase,source_id,code,message,last_seen FROM bundle_import_conflicts
		WHERE project=? AND change_key=? AND reviewed_at IS NULL ORDER BY last_seen DESC,id DESC LIMIT 100`, scope.Project, scope.Change)
	if err != nil {
		return nil, err
	}
	out := []storage.PlanImportConflict{}
	for rows.Next() {
		var item storage.PlanImportConflict
		var seen int64
		if err := rows.Scan(&item.ID, &item.Phase, &item.SourceID, &item.Code, &item.Message, &seen); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		item.LastSeen = time.UnixMilli(seen).UTC()
		out = append(out, item)
	}
	return out, rows.Err()
}

func ReviewPlanImportConflict(ctx context.Context, db *sql.DB, in storage.ReviewPlanImportConflictInput, actor string, now int64) (bool, error) {
	result, err := db.ExecContext(ctx, `UPDATE bundle_import_conflicts SET reviewed_at=coalesce(reviewed_at,?),
		reviewed_by=coalesce(reviewed_by,?) WHERE project=? AND change_key=? AND id=?`, now, actor, in.Project, in.Change, in.ID)
	if err != nil {
		return false, err
	}
	matched, err := result.RowsAffected()
	return matched != 0, err
}
