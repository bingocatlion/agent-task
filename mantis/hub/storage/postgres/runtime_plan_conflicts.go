// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) RecordRuntimePlanConflict(ctx context.Context, key storage.ProjectKey, token, change string, in storage.PlanImportConflict) error {
	return taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		_, now, err := lockReviewActor(ctx, tx, key, token, true)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO mantis.plan_import_conflicts(tenant_id,project_id,change_key,id,phase,source_id,code,message,last_seen)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(tenant_id,project_id,change_key,id) DO UPDATE SET
			last_seen=EXCLUDED.last_seen,reviewed_at=NULL,reviewed_by=NULL`, key.Tenant, key.Project, change, in.ID,
			in.Phase, in.SourceID, in.Code, in.Message, now)
		return err
	})
}

func (s *Schema) ListRuntimePlanConflicts(ctx context.Context, key storage.ProjectKey, token, change string) ([]storage.PlanImportConflict, error) {
	var out []storage.PlanImportConflict
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if _, _, err := lockReviewActor(ctx, tx, key, token, true); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id,phase,source_id,code,message,last_seen FROM mantis.plan_import_conflicts
			WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND reviewed_at IS NULL ORDER BY last_seen DESC,id DESC LIMIT 100`,
			key.Tenant, key.Project, change)
		if err != nil {
			return err
		}
		out, err = pgx.AppendRows([]storage.PlanImportConflict{}, rows, pgx.RowToStructByPos[storage.PlanImportConflict])
		for i := range out {
			out[i].LastSeen = out[i].LastSeen.UTC()
		}
		return err
	})
	return out, err
}

func (s *Schema) ReviewRuntimePlanConflict(ctx context.Context, key storage.ProjectKey, token, change, id string) error {
	return taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, now, err := lockReviewActor(ctx, tx, key, token, true)
		if err != nil {
			return err
		}
		reviewed, err := tx.Exec(ctx, `UPDATE mantis.plan_import_conflicts SET reviewed_at=COALESCE(reviewed_at,$5),reviewed_by=COALESCE(reviewed_by,$6)
			WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND id=$4`, key.Tenant, key.Project, change, id, now, actor.id)
		if err == nil && reviewed.RowsAffected() == 0 {
			return claimFault("NOT_FOUND", "OpenSpec conflict not found in the selected change.")
		}
		return err
	})
}
