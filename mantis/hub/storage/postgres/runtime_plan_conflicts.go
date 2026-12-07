// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func checkPlanConflictProtection(ctx context.Context, db catalog) error {
	var valid bool
	err := db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_attribute
		WHERE attrelid='mantis.plan_import_conflicts'::regclass AND attname='message_ciphertext'
		  AND atttypid='bytea'::regtype AND NOT attisdropped AND NOT attnotnull)
		AND EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='mantis.plan_import_conflicts'::regclass
		  AND contype='c' AND convalidated AND conname='plan_conflict_ciphertext_excludes_plaintext'
		  AND pg_get_expr(conbin,conrelid)=$1)`, "((message_ciphertext IS NULL) OR (message = ''::text))").Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return errors.New("PostgreSQL OpenSpec conflict protection differs from the migration catalog")
	}
	return nil
}

func (s *Schema) RecordRuntimePlanConflict(ctx context.Context, key storage.ProjectKey, token, change string, in storage.PlanImportConflict) error {
	return s.recordRuntimePlanConflictOn(ctx, s.pool, key, token, change, in)
}

func (s *Schema) recordRuntimePlanConflictOn(ctx context.Context, database transactionStarter, key storage.ProjectKey, token, change string,
	in storage.PlanImportConflict,
) error {
	var ciphertext []byte
	return s.runPlanCommandWithRecovery(ctx, database, key, token, in.ID, func(tx pgx.Tx, keys runtimePlanKeys, _ string, now time.Time, replayOnly bool) error {
		if replayOnly {
			// Review retains the envelope. Every new observation replaces it.
			var confirmed bool
			err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.plan_import_conflicts
				WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND id=$4 AND message_ciphertext=$5)`,
				key.Tenant, key.Project, change, in.ID, ciphertext).Scan(&confirmed)
			if err == nil && !confirmed {
				return errUnknownTaskCommit
			}
			return err
		}
		var err error
		ciphertext, err = keys.seal([]byte(in.Message), storage.PlanConflictMessageDomain, change, in.ID, in.Phase, in.SourceID, in.Code)
		if err != nil {
			return err
		}
		written, err := tx.Exec(ctx, `INSERT INTO mantis.plan_import_conflicts AS prior(tenant_id,project_id,change_key,id,phase,source_id,code,message,message_ciphertext,last_seen)
			VALUES($1,$2,$3,$4,$5,$6,$7,'',$8,$9) ON CONFLICT(tenant_id,project_id,change_key,id) DO UPDATE SET
			message='',message_ciphertext=EXCLUDED.message_ciphertext,last_seen=EXCLUDED.last_seen,reviewed_at=NULL,reviewed_by=NULL
			WHERE (prior.phase,prior.source_id,prior.code)=(EXCLUDED.phase,EXCLUDED.source_id,EXCLUDED.code)`, key.Tenant, key.Project, change, in.ID,
			in.Phase, in.SourceID, in.Code, ciphertext, now)
		if err == nil && written.RowsAffected() != 1 {
			return claimFault("CONFLICT", "The OpenSpec conflict ID already identifies a different observation.")
		}
		return err
	})
}

func (s *Schema) ListRuntimePlanConflicts(ctx context.Context, key storage.ProjectKey, token, change string) ([]storage.PlanImportConflict, error) {
	var out []storage.PlanImportConflict
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if _, _, err := lockReviewActor(ctx, tx, key, token, true); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id,phase,source_id,code,message,last_seen,message_ciphertext FROM mantis.plan_import_conflicts
			WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND reviewed_at IS NULL ORDER BY last_seen DESC,id DESC LIMIT 100`,
			key.Tenant, key.Project, change)
		if err != nil {
			return err
		}
		type conflictRow struct {
			item storage.PlanImportConflict
			body []byte
		}
		stored, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (conflictRow, error) {
			var conflict conflictRow
			item := &conflict.item
			err := row.Scan(&item.ID, &item.Phase, &item.SourceID, &item.Code, &item.Message, &item.LastSeen, &conflict.body)
			return conflict, err
		})
		if err != nil {
			return err
		}
		out = make([]storage.PlanImportConflict, 0, len(stored))
		var keys runtimePlanKeys
		for _, row := range stored {
			item := row.item
			if row.body != nil {
				if keys.keyring == nil {
					keys, err = s.runtimePlanKeys(ctx, tx, key, false)
					if err != nil {
						return err
					}
				}
				raw, err := keys.open(row.body, storage.PlanConflictMessageDomain, change, item.ID, item.Phase, item.SourceID, item.Code)
				if err != nil {
					return err
				}
				item.Message = string(raw)
				clear(raw)
			}
			item.LastSeen = item.LastSeen.UTC()
			out = append(out, item)
		}
		return nil
	})
	return out, err
}

func (s *Schema) ReviewRuntimePlanConflict(ctx context.Context, key storage.ProjectKey, token string, in storage.ReviewPlanImportConflictInput) error {
	return s.reviewRuntimePlanConflictOn(ctx, s.pool, key, token, in)
}

func (s *Schema) reviewRuntimePlanConflictOn(ctx context.Context, database transactionStarter, key storage.ProjectKey, token string,
	in storage.ReviewPlanImportConflictInput,
) error {
	if in.RequestID != "" && in.Project != key.Project {
		return claimFault("VALIDATION", "Supply the project for this OpenSpec conflict.")
	}
	return s.runOwnerPlanCommandWithRecovery(ctx, database, key, token, in.RequestID, func(tx pgx.Tx, actor reviewActor, now time.Time, replayOnly bool) error {
		return in.Record(ctx, commandReceipts{tx, key.Tenant}, replayOnly, func() error {
			var pending bool
			if in.RequestID != "" {
				err := tx.QueryRow(ctx, `SELECT reviewed_at IS NULL FROM mantis.plan_import_conflicts
					WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND id=$4`, key.Tenant, key.Project, in.Change, in.ID).Scan(&pending)
				if errors.Is(err, pgx.ErrNoRows) {
					return claimFault("NOT_FOUND", "OpenSpec conflict not found in the selected change.")
				}
				if err != nil {
					return err
				}
			}
			reviewed, err := tx.Exec(ctx, `UPDATE mantis.plan_import_conflicts SET reviewed_at=COALESCE(reviewed_at,$5),reviewed_by=COALESCE(reviewed_by,$6)
				WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND id=$4`, key.Tenant, key.Project, in.Change, in.ID, now, actor.id)
			if err != nil {
				return err
			}
			if reviewed.RowsAffected() == 0 {
				return claimFault("NOT_FOUND", "OpenSpec conflict not found in the selected change.")
			}
			if pending {
				_, err = appendTaskEvent(ctx, tx, key, "", actor.id, storage.PlanConflictReviewEvent, "", now)
			}
			return err
		})
	})
}
