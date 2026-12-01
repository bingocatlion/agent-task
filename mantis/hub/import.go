package hub

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"strings"
)

func validateImport(in ImportInput) error {
	if !validID(in.Change) || len(in.Entries) == 0 || len(in.Entries) > 2000 || len(in.Goal) > 4096 {
		return fault("VALIDATION", "Supply a valid change and 1–2000 checklist entries.")
	}
	all := map[string]ImportEntry{}
	for _, e := range in.Entries {
		if !validID(e.Key) || strings.TrimSpace(e.Title) == "" || len(e.Title) > 4096 || !validFingerprint(e.Fingerprint) {
			return fault("VALIDATION", "Invalid checklist entry.")
		}
		if _, ok := all[e.Key]; ok {
			return fault("CONFLICT", "Duplicate checklist identity.")
		}
		all[e.Key] = e
	}
	state := map[string]uint8{}
	var visit func(string) bool
	visit = func(key string) bool {
		if state[key] == 1 {
			return false
		}
		if state[key] == 2 {
			return true
		}
		entry, ok := all[key]
		if !ok {
			return false
		}
		state[key] = 1
		for _, dep := range entry.Dependencies {
			if !visit(dep) {
				return false
			}
		}
		state[key] = 2
		return true
	}
	for key := range all {
		if !visit(key) {
			return fault("VALIDATION", "Dependencies must reference this change and be acyclic.")
		}
	}
	return nil
}

func validFingerprint(v string) bool {
	if len(v) != 64 {
		return false
	}
	_, err := hex.DecodeString(v)
	return err == nil
}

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
	return inTx(ctx, s.db, func(tx *sql.Tx) ([]Task, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return nil, err
		}
		now := s.now().UnixMilli()
		if _, err := tx.ExecContext(ctx, `INSERT INTO plans(project,change_key,goal,updated) VALUES(?,?,?,?)
			ON CONFLICT(project,change_key) DO UPDATE SET
			goal=CASE WHEN excluded.goal='' THEN plans.goal ELSE excluded.goal END,updated=excluded.updated`,
			in.Project, in.Change, in.Goal, now); err != nil {
			return nil, err
		}
		out := make([]Task, 0, len(in.Entries))
		ids := map[string]string{}
		fresh := map[string]bool{}
		for i, e := range in.Entries {
			inserted, err := importRow(ctx, tx, in, e, i)
			if err != nil {
				return nil, err
			}
			task, err := scanTask(tx.QueryRowContext(ctx, "SELECT "+taskColumns+" FROM tasks WHERE project=? AND change_key=? AND spec_key=?", in.Project, in.Change, e.Key))
			if err != nil {
				return nil, err
			}
			ids[e.Key] = task.ID
			fresh[e.Key] = inserted
			out = append(out, task)
		}
		for _, e := range in.Entries {
			id := ids[e.Key]
			if err := setDependencies(ctx, tx, id, e.Dependencies, ids, fresh[e.Key]); err != nil {
				return nil, err
			}
		}
		if err := event(ctx, tx, in.Project, "", actor.ID, "plan_imported", "", now); err != nil {
			return nil, err
		}
		return out, nil
	})
}

func importRow(ctx context.Context, tx *sql.Tx, in ImportInput, e ImportEntry, position int) (bool, error) {
	var fingerprint string
	err := tx.QueryRowContext(ctx, `SELECT fingerprint FROM tasks WHERE project=? AND change_key=? AND spec_key=?`, in.Project, in.Change, e.Key).Scan(&fingerprint)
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
	_, err = tx.ExecContext(ctx, `INSERT INTO tasks(id,project,change_key,spec_key,title,fingerprint,position,priority,status,spec_synced)
		VALUES(?,?,?,?,?,?,?,?,?,?)`, randomID("t_"), in.Project, in.Change, e.Key, e.Title, e.Fingerprint, position, e.Priority, status, e.Done)
	return err == nil, err
}

func setDependencies(ctx context.Context, tx *sql.Tx, id string, keys []string, ids map[string]string, fresh bool) error {
	wanted := make(map[string]bool, len(keys))
	for _, key := range keys {
		wanted[ids[key]] = true
	}
	if fresh {
		for prerequisite := range wanted {
			if _, err := tx.ExecContext(ctx, "INSERT INTO task_deps(task_id,prerequisite) VALUES(?,?)", id, prerequisite); err != nil {
				return err
			}
		}
		return nil
	}
	// Existing tasks retain their dependency edges across imports.
	rows, err := tx.QueryContext(ctx, "SELECT prerequisite FROM task_deps WHERE task_id=?", id)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var prerequisite string
		if err := rows.Scan(&prerequisite); err != nil {
			return err
		}
		if !wanted[prerequisite] {
			return fault("CONFLICT", "An existing task's dependencies changed.")
		}
		delete(wanted, prerequisite)
	}
	if len(wanted) != 0 {
		return fault("CONFLICT", "An existing task's dependencies changed.")
	}
	return rows.Err()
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
	rows, err := s.db.QueryContext(ctx, `SELECT id,spec_key,fingerprint,attempt FROM tasks WHERE project=? AND change_key=?
		AND status='done' AND spec_synced=0 ORDER BY position,id`, project, change)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []PendingTask{}
	for rows.Next() {
		var p PendingTask
		if err := rows.Scan(&p.TaskID, &p.Key, &p.Fingerprint, &p.SubmissionRevision); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func (s *Store) Acknowledge(ctx context.Context, actor Actor, in SyncInput) (int, error) {
	return s.updateWriteback(ctx, actor, in, false)
}

// RecordWritebackConflict records a mismatch while leaving the approval and pending writeback intact.
func (s *Store) RecordWritebackConflict(ctx context.Context, actor Actor, in SyncInput) (int, error) {
	return s.updateWriteback(ctx, actor, in, true)
}

func (s *Store) updateWriteback(ctx context.Context, actor Actor, in SyncInput, conflict bool) (int, error) {
	if err := ownerOnly(actor); err != nil {
		return 0, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return 0, err
	}
	if !validID(in.Change) || len(in.Tasks) > 2000 {
		return 0, fault("VALIDATION", "Invalid writeback acknowledgement.")
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (int, error) {
		for _, p := range in.Tasks {
			var synced, recordedConflict bool
			err := tx.QueryRowContext(ctx, `SELECT spec_synced,spec_sync_conflict FROM tasks
				WHERE project=? AND change_key=? AND id=? AND spec_key=? AND fingerprint=? AND status='done'
				AND (attempt=? OR (?=0 AND NOT EXISTS
					(SELECT 1 FROM task_notes WHERE task_id=tasks.id AND kind='review_reject')))`,
				in.Project, in.Change, p.TaskID, p.Key, p.Fingerprint, p.SubmissionRevision, p.SubmissionRevision).
				Scan(&synced, &recordedConflict)
			if errors.Is(err, sql.ErrNoRows) {
				return 0, fault("CONFLICT", "The writeback report no longer matches an approved submission.")
			}
			if err != nil {
				return 0, err
			}
			if synced || (conflict && recordedConflict) {
				continue
			}
			if _, err := tx.ExecContext(ctx, `UPDATE tasks SET spec_synced=?,spec_sync_conflict=? WHERE id=?`,
				!conflict, conflict, p.TaskID); err != nil {
				return 0, err
			}
			kind := "spec_synced"
			if conflict {
				kind = "spec_sync_conflict"
			}
			if err := event(ctx, tx, in.Project, p.TaskID, actor.ID, kind, "done", s.now().UnixMilli()); err != nil {
				return 0, err
			}
		}
		return len(in.Tasks), nil
	})
}
