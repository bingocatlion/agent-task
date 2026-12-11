// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

// ReadActiveLeaseReferences returns currently held work and the latest review feedback.
func ReadActiveLeaseReferences(ctx context.Context, tx *sql.Tx, project, agent string, now int64) ([]storage.RuntimeLeaseReference, error) {
	rows, err := tx.QueryContext(ctx, `SELECT t.id,t.attempt,t.lease_generation,t.lease_until,
		COALESCE((SELECT body FROM task_notes WHERE task_id=t.id AND kind='review_reject' ORDER BY seq DESC LIMIT 1),'')
		FROM tasks t WHERE project=? AND claimed_by=? AND status='doing' AND lease_until>?
		ORDER BY t.lease_until,t.id`, project, agent, now)
	if err != nil {
		return nil, err
	}
	var result []storage.RuntimeLeaseReference
	for rows.Next() {
		var ref storage.RuntimeLeaseReference
		var until int64
		if err := rows.Scan(&ref.TaskID, &ref.Attempt, &ref.LeaseGeneration, &until, &ref.ReviewFeedback); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		ref.LeaseUntil = time.UnixMilli(until).UTC()
		result = append(result, ref)
	}
	return result, rows.Err()
}

const taskSummaryColumns = "id,project,change_key,spec_key,title,status,attempt,priority,claimed_by,lease_until,spec_synced,spec_sync_conflict,version,source,labels,human_only,lease_generation,return_submission_revision"
const stageColumns = `,(SELECT id FROM task_mvp_stage WHERE task_id=tasks.id),(SELECT name FROM task_mvp_stage WHERE task_id=tasks.id),CASE WHEN status='done' THEN EXISTS(SELECT 1 FROM task_notes n WHERE n.task_id=tasks.id AND n.kind='review_approve') ELSE 0 END`

// Old writers are exercised during staged upgrades. Read the format within
// this transaction so an overlapping upgrade cannot change the projection.
func versionedStageSQL(ctx context.Context, tx *sql.Tx, current, legacy string) (string, error) {
	var version int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return "", err
	}
	if version < 62 {
		return legacy, nil
	}
	return current, nil
}

const dependencySatisfied = `(dep.status='done' OR (p.unblock_on='review' AND dep.status='review'))`

func scanTask(row interface{ Scan(...any) error }) (storage.RuntimeTask, error) {
	var t storage.RuntimeTask
	var holder, stage, stageName sql.NullString
	var lease, returnedRevision sql.NullInt64
	var synced, conflict bool
	var labels string
	err := row.Scan(&t.ID, &t.Project, &t.Change, &t.Key, &t.Title, &t.Status, &t.Attempt, &t.Priority, &holder, &lease,
		&synced, &conflict, &t.Version, &t.Source, &labels, &t.HumanOnly, &t.Generation, &returnedRevision, &t.Description, &stage, &stageName, &t.ReviewedDone)
	if stage.Valid {
		t.MVPStage = &storage.MVPStage{ID: stage.String, Name: stageName.String}
	}
	if err != nil {
		return t, err
	}
	if err := json.Unmarshal([]byte(labels), &t.Labels); err != nil {
		return t, err
	}
	t.Holder = holder.String
	if returnedRevision.Valid {
		t.Revision = returnedRevision.Int64
	} else if t.Status == "review" || t.Status == "done" {
		t.Revision = t.Attempt
	}
	if t.Status == "done" && t.Source == "openspec" {
		switch {
		case synced:
			t.SyncStatus = "synced"
		case conflict:
			t.SyncStatus = "conflict"
		default:
			t.SyncStatus = "pending"
		}
	}
	if lease.Valid {
		at := time.UnixMilli(lease.Int64).UTC()
		t.LeaseUntil = &at
	}
	return t, nil
}

// ReadTask reads a task within the caller's authorization or mutation transaction.
func ReadTask(ctx context.Context, tx *sql.Tx, project, id string) (storage.RuntimeTask, error) {
	stage, err := versionedStageSQL(ctx, tx, stageColumns, ",NULL,NULL,0")
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	return scanTask(tx.QueryRowContext(ctx, "SELECT "+taskSummaryColumns+",description"+stage+" FROM tasks WHERE project=? AND id=?", project, id))
}

// ReadTaskDetail reads the task, checkpoint, notes and dependencies from one transaction snapshot.
func ReadTaskDetail(ctx context.Context, tx *sql.Tx, project, id string) (storage.RuntimeTask, error) {
	task, err := ReadTask(ctx, tx, project, id)
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	task.Checkpoint, task.Notes, err = readTaskActivity(ctx, tx, id)
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	dependencies, err := ReadTaskDependencies(ctx, tx, project, id)
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	task.Dependencies = dependencies[id]
	return task, nil
}

// ReadTaskBySpec reads the task associated with an OpenSpec checklist coordinate.
func ReadTaskBySpec(ctx context.Context, tx *sql.Tx, project, change, key string) (storage.RuntimeTask, error) {
	stage, err := versionedStageSQL(ctx, tx, stageColumns, ",NULL,NULL,0")
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	return scanTask(tx.QueryRowContext(ctx, "SELECT "+taskSummaryColumns+",description"+stage+" FROM tasks WHERE project=? AND change_key=? AND spec_key=?", project, change, key))
}

// ReadProjectTasks reads board summaries and their prerequisite statuses in one transaction.
func ReadProjectTasks(ctx context.Context, tx *sql.Tx, project, change string) ([]storage.RuntimeTask, error) {
	// Full descriptions are available on task detail. Keep board reads bounded
	// by the number of summaries rather than by the stored Markdown size.
	stage, err := versionedStageSQL(ctx, tx, stageColumns, ",NULL,NULL,0")
	if err != nil {
		return nil, err
	}
	query := "SELECT " + taskSummaryColumns + ",''" + stage + " FROM tasks WHERE project=?"
	args := []any{project}
	if change != "" {
		query += " AND change_key=?"
		args = append(args, change)
	}
	rows, err := tx.QueryContext(ctx, query+" ORDER BY change_key,position,id", args...)
	if err != nil {
		return nil, err
	}
	tasks := []storage.RuntimeTask{}
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	dependencies, err := readTaskDependencies(ctx, tx, project, "", change)
	if err != nil {
		return nil, err
	}
	for i := range tasks {
		tasks[i].Dependencies = dependencies[tasks[i].ID]
	}
	return tasks, nil
}

// ReadTaskDependencies groups enabled dependencies by task. An empty taskID selects the project.
func ReadTaskDependencies(ctx context.Context, tx *sql.Tx, project, taskID string) (map[string][]storage.RuntimeDependency, error) {
	return readTaskDependencies(ctx, tx, project, taskID, "")
}

func readTaskDependencies(ctx context.Context, tx *sql.Tx, project, taskID, change string) (map[string][]storage.RuntimeDependency, error) {
	query := `SELECT t.id,dep.id,dep.change_key,dep.spec_key,dep.title,dep.status,` + dependencySatisfied + `
		FROM tasks t JOIN projects p ON p.id=t.project JOIN task_deps d ON d.task_id=t.id
		JOIN tasks dep ON dep.id=d.prerequisite AND dep.project=t.project
		WHERE t.project=? AND d.enabled=1 AND (?='' OR t.id=?)`
	args := []any{project, taskID, taskID}
	if change != "" {
		query += " AND t.change_key=?"
		args = append(args, change)
	}
	rows, err := tx.QueryContext(ctx, query+" ORDER BY t.id,dep.change_key,dep.position,dep.id", args...)
	if err != nil {
		return nil, err
	}
	dependencies := make(map[string][]storage.RuntimeDependency)
	for rows.Next() {
		var task string
		var dep storage.RuntimeDependency
		if err := rows.Scan(&task, &dep.ID, &dep.Change, &dep.Key, &dep.Title, &dep.Status, &dep.Satisfied); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		dependencies[task] = append(dependencies[task], dep)
	}
	return dependencies, rows.Err()
}

// readTaskActivity reads the current checkpoint and full chronological task notes.
func readTaskActivity(ctx context.Context, tx *sql.Tx, taskID string) (*storage.TaskCheckpoint, []storage.RuntimeNote, error) {
	checkpoint := &storage.TaskCheckpoint{}
	var payload string
	var at int64
	err := tx.QueryRowContext(ctx, "SELECT payload,author,updated FROM snapshots WHERE task_id=?", taskID).Scan(&payload, &checkpoint.Author, &at)
	switch {
	case err == nil:
		if err := json.Unmarshal([]byte(payload), &checkpoint.Snapshot); err != nil {
			return nil, nil, err
		}
		checkpoint.SavedAt = time.UnixMilli(at).UTC()
	case errors.Is(err, sql.ErrNoRows):
		checkpoint = nil
	default:
		return nil, nil, err
	}

	rows, err := tx.QueryContext(ctx, "SELECT seq,author,kind,body,created FROM task_notes WHERE task_id=? ORDER BY seq", taskID)
	if err != nil {
		return nil, nil, err
	}
	notes := []storage.RuntimeNote{}
	for rows.Next() {
		var note storage.RuntimeNote
		if err := rows.Scan(&note.ID, &note.Author, &note.Kind, &note.Body, &at); err != nil {
			return nil, nil, errors.Join(err, rows.Close())
		}
		note.Created = time.UnixMilli(at).UTC()
		notes = append(notes, note)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return checkpoint, notes, nil
}
