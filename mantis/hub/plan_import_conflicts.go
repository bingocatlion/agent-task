package hub

import (
	"context"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type PlanImportConflict = storage.PlanImportConflict
type ReviewPlanImportConflictInput = storage.ReviewPlanImportConflictInput

func (s *Store) reportPlanImportConflict(ctx context.Context, project, change, phase, source string, err error) error {
	if err == nil {
		return nil
	}
	f := PublicFault(err)
	if f.Code != "CONFLICT" && f.Code != "VERSION_CONFLICT" && f.Code != "DEPENDENCY_CYCLE" {
		return err
	}
	id := "import_conflict_" + hash(project+"\x00"+change+"\x00"+phase+"\x00"+source+"\x00"+f.Code+"\x00"+f.Message)
	recordErr := sqlite.RecordPlanImportConflict(ctx, s.db, project, change, PlanImportConflict{
		ID: id, Phase: phase, SourceID: source, Code: f.Code, Message: f.Message, LastSeen: s.now(),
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
	return sqlite.ListPlanImportConflicts(ctx, s.db, scope)
}

func (s *Store) ReviewPlanImportConflict(ctx context.Context, actor Actor, in ReviewPlanImportConflictInput) (empty, error) {
	if err := importAccess(actor, in.Project); err != nil {
		return empty{}, err
	}
	if !validID(in.Change) || !validID(in.ID) {
		return empty{}, fault("VALIDATION", "Supply a valid change and conflict ID.")
	}
	matched, err := sqlite.ReviewPlanImportConflict(ctx, s.db, in, actor.ID, s.now().UnixMilli())
	if err == nil && !matched {
		return empty{}, fault("NOT_FOUND", "OpenSpec conflict not found in the selected change.")
	}
	return empty{}, err
}
