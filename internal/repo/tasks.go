package repo

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"gorm.io/gorm"
)

// ---------- Tasks ----------

func (r *TasksRepo) Tasks() []domain.Task {
	out := payloadList[domain.Task](r.DB, "tasks", "")
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out
}

// Keep the newest-first order of Tasks without loading unrelated payloads.
func (r *TasksRepo) taskLinkForRun(runID string) (string, string, bool) {
	if runID == "" {
		return "", "", false
	}
	var row taskRow
	query := r.DB.Select("id", "issue_id", "run_id").Where("run_id = ?", runID)
	if r.isMySQL() {
		// Retain the indexed predicate, then discard collation aliases before LIMIT.
		query = query.Where("CAST(run_id AS BINARY) = CAST(? AS BINARY)", runID)
	}
	result := query.Order("created_at DESC, id DESC").Limit(1).Find(&row)
	if result.Error != nil || row.RunID != runID || row.ID == "" || row.IssueID == "" {
		return "", "", false
	}
	return row.ID, row.IssueID, true
}

func (r *TasksRepo) Task(id string) (domain.Task, bool) {
	return payloadOne[domain.Task](r.DB, "tasks", id)
}

func (r *TasksRepo) hasNoManagedDispatchAttempt() string {
	if r.isMySQL() {
		// Legacy Task IDs and the ledger can be stored in columns with different
		// collations. Compare the exact stored identities.
		return "NOT EXISTS (SELECT 1 FROM issue_dispatch_attempts WHERE CAST(task_id AS BINARY) = CAST(tasks.id AS BINARY))"
	}
	return "NOT EXISTS (SELECT 1 FROM issue_dispatch_attempts WHERE task_id = tasks.id)"
}

// ReleaseTaskReservation removes an unstarted dispatch so it can be retried.
func (r *TasksRepo) ReleaseTaskReservation(id string) error {
	return r.DB.Where("id = ? AND status = ? AND COALESCE(run_id, '') = ''", id, "queued").
		Where(r.hasNoManagedDispatchAttempt()).Delete(&taskRow{}).Error
}

func (r *TasksRepo) PutTask(v domain.Task) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		var existing taskRow
		err := r.locking(tx).Where("id = ?", v.ID).Take(&existing).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		found := err == nil
		var old domain.Task
		if found {
			if err := jsonUnmarshal(existing.Payload, &old); err != nil {
				return err
			}
		}
		_, ledger, err := latestIssueDispatchAttempt(tx, v.ID)
		if err != nil {
			return err
		}
		if ledger || old.DispatchGeneration != 0 || v.DispatchGeneration != 0 {
			if !found || v.DispatchGeneration != old.DispatchGeneration || v.IssueID != old.IssueID ||
				v.RunID == "" || v.RunID != old.RunID || issuestore.IsAbandonedDispatch(old) {
				return dispatchAttemptConflict()
			}
			v.DispatchReservedAt = old.DispatchReservedAt
		}
		now := time.Now().UTC()
		v.CreatedAt, v.UpdatedAt = now, now
		if found {
			v.CreatedAt = old.CreatedAt
		}
		return upsert(tx, "tasks", map[string]any{
			"id": v.ID, "issue_id": v.IssueID, "run_id": v.RunID, "status": v.Status,
			"payload": mustJSON(v), "created_at": timePtr(v.CreatedAt), "updated_at": timePtr(v.UpdatedAt),
		})
	}, r.admissionTxOptions()...)
}

// UpdateTaskStatus reconciles an existing task without re-creating it if its
// issue and execution history were deleted in the meantime.
func (r *TasksRepo) UpdateTaskStatus(v domain.Task, status string) error {
	return updateTaskStatus(r.taskStatusQuery(r.DB, v), v, status)
}

// UpdateTaskStatusFromRun also fences changes made by Run controls against
// a newer Run outcome or a move of the linked issue to another project.
func (r *TasksRepo) UpdateTaskStatusFromRun(v domain.Task, run domain.Run, status string) error {
	return updateTaskStatus(r.taskStatusFromRunQuery(r.DB, v, run), v, status)
}

func (r *TasksRepo) taskStatusFromRunQuery(db *gorm.DB, v domain.Task, run domain.Run) *gorm.DB {
	query := r.taskStatusQuery(db, v).
		Where("EXISTS (SELECT 1 FROM runs WHERE id = ? AND status = ?)", run.ID, run.Status)
	if projectID := run.ExecutionContext.ProjectID; projectID != "" && v.IssueID != "" {
		legacyProject := r.sqlColumnJSONText("i.payload", "projectId")
		query = query.Where("EXISTS (SELECT 1 FROM issues AS i WHERE i.id = ? AND COALESCE(NULLIF(i.project_id, ''), NULLIF("+
			legacyProject+", 'null'), '') = ?)", v.IssueID, projectID)
	}
	return query
}

func (r *TasksRepo) taskStatusQuery(db *gorm.DB, v domain.Task) *gorm.DB {
	query := db.Model(&taskRow{}).Where("id = ? AND issue_id = ? AND COALESCE(run_id, '') = ?", v.ID, v.IssueID, v.RunID)
	if v.RunID == "" {
		query = query.Where(r.hasNoManagedDispatchAttempt())
	}
	return query
}

func updateTaskStatus(query *gorm.DB, task domain.Task, status string) error {
	task.Status, task.UpdatedAt = status, time.Now().UTC()
	return query.Updates(map[string]any{"status": task.Status, "payload": mustJSON(task), "updated_at": timePtr(task.UpdatedAt)}).Error
}

// createTask uses the task's primary key as the cross-instance idempotency key.
func (r *TasksRepo) createTask(tx *gorm.DB, v domain.Task) (domain.Task, bool, error) {
	if strings.TrimSpace(v.ID) == "" || strings.TrimSpace(v.IssueID) == "" {
		return domain.Task{}, false, fmt.Errorf("task id and issue id are required")
	}
	now := time.Now().UTC()
	v.CreatedAt, v.UpdatedAt = now, now
	created, err := insertIgnore(tx, "tasks", map[string]any{
		"id": v.ID, "issue_id": v.IssueID, "run_id": v.RunID, "status": v.Status,
		"payload": mustJSON(v), "created_at": timePtr(v.CreatedAt), "updated_at": timePtr(v.UpdatedAt),
	})
	if err == nil && created {
		return v, true, nil
	}
	if err != nil && !errors.Is(err, gorm.ErrDuplicatedKey) {
		return domain.Task{}, false, err
	}
	existing, ok := payloadOne[domain.Task](tx, "tasks", v.ID)
	if !ok {
		return domain.Task{}, false, fmt.Errorf("task reservation was not persisted")
	}
	return existing, false, nil
}

// deleteIssueTasks participates in the issue deletion transaction.
func (r *TasksRepo) deleteIssueTasks(tx *gorm.DB, issueID string) error {
	return tx.Where("issue_id = ?", issueID).Delete(&taskRow{}).Error
}

// IssueHasTasks reports whether the issue was ever dispatched: every LOOP
// dispatch reserves a Task first, and nothing else creates one.
func (r *TasksRepo) IssueHasTasks(issueID string) (bool, error) {
	return issueHasTasks(r.DB, issueID)
}

func issueHasTasks(db *gorm.DB, issueID string) (bool, error) {
	var n int64
	if err := db.Model(&taskRow{}).Where("issue_id = ? AND (COALESCE(status, '') <> ? OR COALESCE(run_id, '') <> '')", issueID,
		issuestore.TaskStatusDispatchAbandoned).Limit(1).Count(&n).Error; err != nil {
		return false, err
	}
	return n > 0, nil
}
