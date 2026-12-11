package hub

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func validateImport(in ImportInput) error {
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return err
	}
	if err := storage.ValidateRuntimePlanImport(storage.RuntimePlanImport{Change: in.Change, Goal: in.Goal,
		RepositoryID: in.RepositoryID, Digest: in.SourceSHA256, Entries: in.Entries}, in.allowCrossChange); err != nil {
		return fault(err.Code, err.Message)
	}
	return nil
}

func validFingerprint(value string) bool { return storage.ValidSHA256(value) }

func (s *Store) Import(ctx context.Context, actor Actor, in ImportInput) ([]Task, error) {
	if err := ownerOnly(actor); err != nil {
		return nil, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if err := validateImport(in); err != nil {
		return nil, err
	}
	cmd := runtimeChecklistImport(in)
	rows, err := runPlanCommandWithRecovery(ctx, s, actor, in.RequestID, func(tx *sql.Tx, replayOnly bool) ([]storage.RuntimeTask, error) {
		return cmd.RecordChecklistImport(ctx, sqlite.Receipts(tx), replayOnly, func() ([]storage.RuntimeTask, error) {
			return s.importInTx(ctx, tx, actor, in)
		})
	})
	if err != nil {
		return nil, err
	}
	return runtimeTasks(rows), nil
}

func runtimeChecklistImport(in ImportInput) storage.RuntimePlanImport {
	return storage.RuntimePlanImport{ProjectKey: storage.ProjectKey{Project: in.Project}, RequestID: in.RequestID,
		MVPStage: in.MVPStage, Change: in.Change, Goal: in.Goal, RepositoryID: in.RepositoryID, Digest: strings.ToLower(in.SourceSHA256), Entries: in.Entries}
}

// importInTx shares validation and publication between legacy and staged imports.
func (s *Store) importInTx(ctx context.Context, tx *sql.Tx, actor Actor, in ImportInput) ([]storage.RuntimeTask, error) {
	if err := requireProject(ctx, tx, in.Project); err != nil {
		return nil, err
	}
	now := s.now().UnixMilli()
	if err := sqlite.AdvancePlan(ctx, tx, in.Project, in.Change, in.Goal, now); err != nil {
		return nil, err
	}
	if in.MVPStage != nil {
		if err := assignStage(ctx, tx, in.Project, in.Change, "", *in.MVPStage, true); err != nil {
			return nil, err
		}
	}
	out := make([]storage.RuntimeTask, 0, len(in.Entries))
	ids := map[string]string{}
	fresh := map[string]bool{}
	for i, e := range in.Entries {
		inserted, err := importRow(ctx, tx, in, e, i)
		if err != nil {
			return nil, err
		}
		row, err := sqlite.ReadTaskBySpec(ctx, tx, in.Project, in.Change, e.Key)
		if err != nil {
			return nil, err
		}
		ids[e.Key] = row.ID
		fresh[e.Key] = inserted
		out = append(out, row)
	}
	if in.allowCrossChange {
		if err := resolveCrossChangeDependencies(ctx, tx, in, ids); err != nil {
			return nil, err
		}
	}
	for _, e := range in.Entries {
		id := ids[e.Key]
		if err := setDependencies(ctx, tx, in.Project, id, e.Dependencies, ids, fresh[e.Key]); err != nil {
			return nil, err
		}
	}
	if err := bindPlanSource(ctx, tx, in); err != nil {
		return nil, err
	}
	if err := event(ctx, tx, in.Project, "", actor.ID, "plan_imported", "", now); err != nil {
		return nil, err
	}
	return out, nil
}

func importRow(ctx context.Context, tx *sql.Tx, in ImportInput, e ImportEntry, position int) (bool, error) {
	fingerprint, err := sqlite.ReadChecklistFingerprint(ctx, tx, in.Project, in.Change, e.Key)
	if err == nil {
		if fingerprint != e.Fingerprint {
			return false, fault("CONFLICT", "Checklist text changed for "+e.Key+". Resolve the source conflict before reimporting.")
		}
		return false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	status := "todo"
	if e.Done {
		status = "done"
	}
	err = sqlite.InsertChecklistTask(ctx, tx, randomID("t_"), in.Project, in.Change, status, e, position)
	return err == nil, err
}

func resolveCrossChangeDependencies(ctx context.Context, tx *sql.Tx, in ImportInput, ids map[string]string) error {
	for _, item := range in.Entries {
		for _, reference := range item.Dependencies {
			change, key, explicit := storage.CrossChangePlanDependency(reference, in.Change)
			if !explicit || ids[reference] != "" {
				continue
			}
			id, err := sqlite.ReadImportedTaskID(ctx, tx, in.Project, change, key)
			if errors.Is(err, sql.ErrNoRows) {
				return fault("VALIDATION", "The cross-change prerequisite is absent from this project.")
			}
			if err != nil {
				return err
			}
			ids[reference] = id
		}
	}
	return nil
}

func setDependencies(ctx context.Context, tx *sql.Tx, project, id string, keys []string, ids map[string]string, fresh bool) error {
	wanted := make(map[string]bool, len(keys))
	for _, key := range keys {
		wanted[ids[key]] = true
		if fresh && strings.Contains(key, "/") {
			if err := requireAcyclicPrerequisite(ctx, tx, project, id, ids[key]); err != nil {
				return err
			}
		}
	}
	if fresh {
		for prerequisite := range wanted {
			if err := sqlite.InsertChecklistDependency(ctx, tx, id, prerequisite); err != nil {
				return err
			}
		}
		return nil
	}
	// Existing tasks retain their dependency edges across imports.
	prerequisites, err := sqlite.ListChecklistDependencies(ctx, tx, id)
	if err != nil {
		return err
	}
	for _, prerequisite := range prerequisites {
		if !wanted[prerequisite] {
			return fault("CONFLICT", "An existing task's dependencies changed.")
		}
		delete(wanted, prerequisite)
	}
	if len(wanted) != 0 {
		return fault("CONFLICT", "An existing task's dependencies changed.")
	}
	return nil
}

func (s *Store) Pending(ctx context.Context, actor Actor, project, change string) ([]PendingTask, error) {
	if err := ownerOnly(actor); err != nil {
		return nil, err
	}
	if err := projectAccess(actor, project); err != nil {
		return nil, err
	}
	if !validID(change) {
		return nil, fault("VALIDATION", "A valid change is required.")
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) ([]PendingTask, error) {
		return sqlite.ListPendingWriteback(ctx, tx, project, change)
	})
}
