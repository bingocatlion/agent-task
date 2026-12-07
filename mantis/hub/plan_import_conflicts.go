package hub

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type PlanImportConflict = storage.PlanImportConflict
type ReviewPlanImportConflictInput = storage.ReviewPlanImportConflictInput

func (s *Store) reportPlanImportConflict(ctx context.Context, actor Actor, project, change, phase, source string, err error) error {
	if err == nil || storage.IsReceiptParameterConflict(err) {
		return err
	}
	f := PublicFault(err)
	if f.Code != "CONFLICT" && f.Code != "VERSION_CONFLICT" && f.Code != "DEPENDENCY_CYCLE" {
		return err
	}
	id := "import_conflict_" + hash(project+"\x00"+change+"\x00"+phase+"\x00"+source+"\x00"+f.Code+"\x00"+f.Message)
	var ciphertext []byte
	_, recordErr := runPlanCommandWithRecovery(ctx, s, actor, id, func(tx *sql.Tx, replayOnly bool) (empty, error) {
		if replayOnly {
			return empty{}, sqlite.ConfirmPlanImportConflict(ctx, tx, project, change, id, ciphertext)
		}
		protection, err := s.planContentWriter(ctx, tx)
		if err != nil {
			return empty{}, err
		}
		binding, err := storage.PlanConflictMessageBinding(change, id, phase, source, f.Code)
		if err != nil {
			return empty{}, err
		}
		ciphertext, err = protection.keys.Seal(protection.namespace, project, binding, []byte(f.Message))
		if err != nil {
			return empty{}, err
		}
		item := PlanImportConflict{ID: id, Phase: phase, SourceID: source, Code: f.Code, LastSeen: s.now()}
		return empty{}, sqlite.RecordPlanImportConflict(ctx, tx, project, change, item, ciphertext)
	})
	return errors.Join(err, recordErr)
}

func (s *Store) PlanImportConflicts(ctx context.Context, actor Actor, scope PlanImportHistoryInput) ([]PlanImportConflict, error) {
	if err := importAccess(actor, scope.Project); err != nil {
		return nil, err
	}
	if !validID(scope.Change) {
		return nil, fault("VALIDATION", "A valid change is required.")
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) ([]PlanImportConflict, error) {
		rows, err := sqlite.ListPlanImportConflicts(ctx, tx, scope)
		if err != nil {
			return nil, err
		}
		out := make([]PlanImportConflict, 0, len(rows))
		var protection hubContentProtection
		for _, row := range rows {
			item := row.PlanImportConflict
			if row.Ciphertext != nil {
				if protection.keys == nil {
					protection, err = s.readContentProtection(ctx, tx)
					if err != nil {
						return nil, err
					}
					if err := protection.verifyKeys(ctx, tx); err != nil {
						return nil, err
					}
				}
				binding, err := storage.PlanConflictMessageBinding(scope.Change, item.ID, item.Phase, item.SourceID, item.Code)
				if err != nil {
					return nil, err
				}
				body, err := protection.keys.Open(protection.namespace, scope.Project, binding, row.Ciphertext)
				if err != nil {
					return nil, err
				}
				item.Message = string(body)
				clear(body)
			}
			out = append(out, item)
		}
		return out, nil
	})
}

func (s *Store) ReviewPlanImportConflict(ctx context.Context, actor Actor, in ReviewPlanImportConflictInput) (empty, error) {
	if err := importAccess(actor, in.Project); err != nil {
		return empty{}, err
	}
	if !validID(in.Change) || !validID(in.ID) {
		return empty{}, fault("VALIDATION", "Supply a valid change and conflict ID.")
	}
	return runPlanCommandWithRecovery(ctx, s, actor, in.RequestID, func(tx *sql.Tx, replayOnly bool) (empty, error) {
		return empty{}, in.Record(ctx, sqlite.Receipts(tx), replayOnly, func() error {
			now := s.now().UnixMilli()
			changed, err := sqlite.ReviewPlanImportConflict(ctx, tx, in, actor.ID, now)
			if errors.Is(err, sql.ErrNoRows) {
				return fault("NOT_FOUND", "OpenSpec conflict not found in the selected change.")
			}
			if err == nil && changed && in.RequestID != "" {
				err = event(ctx, tx, in.Project, "", actor.ID, storage.PlanConflictReviewEvent, "", now)
			}
			return err
		})
	})
}
