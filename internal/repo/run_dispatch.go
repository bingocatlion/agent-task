// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"errors"
	"time"

	"agentflow/internal/domain"

	"gorm.io/gorm"
)

var (
	ErrRunDispatchNotFound = errors.New("dispatch key not found")
	ErrRunDispatchConflict = errors.New("dispatch key already exists with different input")
	ErrRunDispatchDeleted  = errors.New("the run for this dispatch key was deleted")
	ErrRunDispatchSealed   = errors.New("dispatch key was closed before a run was created")
	ErrRunDispatchClosed   = errors.New("terminal dispatch cannot be restarted in place; retry the task in Mantis Hub")
	errRunDispatchExists   = errors.New("dispatch key already exists")
)

// RunDispatch binds one project-scoped request to a run for the lifetime of the key.
type RunDispatch struct {
	ProjectID   string    `gorm:"size:64;primaryKey;not null"`
	DispatchKey string    `gorm:"size:128;primaryKey;not null"`
	Fingerprint string    `gorm:"size:64;not null"`
	RunID       string    `gorm:"size:64;not null;index:idx_run_dispatch_run"`
	CreatedAt   time.Time `gorm:"precision:3;not null"`
}

func (RunDispatch) TableName() string { return "run_dispatch_keys" }

func (r *RunsRepo) RequireRunRestartable(runID string) error {
	return r.requireRunRestartable(r.DB, runID)
}

// DispatchChildRunIDs includes children detached by a workflow rework.
func (r *RunsRepo) DispatchChildRunIDs(runID string) ([]string, error) {
	var ids []string
	parent := "COALESCE(quota_parent_run_id, " + r.sqlExecutionContextJSONText("parentRunId") + ", '')"
	err := r.DB.Model(&runRow{}).Where(parent+" = ?", runID).Pluck("id", &ids).Error
	return ids, err
}

func (r *RunsRepo) requireRunRestartable(tx *gorm.DB, runID string) error {
	parentExpr := "COALESCE(quota_parent_run_id, " + r.sqlExecutionContextJSONText("parentRunId") + ", '') AS parent_id"
	seen := map[string]bool{}
	for runID != "" && !seen[runID] {
		seen[runID] = true
		var association RunDispatch
		err := tx.Select("run_id").Where("run_id = ?", runID).Take(&association).Error
		if err == nil {
			return ErrRunDispatchClosed
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		var row struct{ ParentID string }
		if err := tx.Model(&runRow{}).Select(parentExpr).Where("id = ?", runID).Scan(&row).Error; err != nil {
			return err
		}
		runID = row.ParentID
	}
	return nil
}

// RunForDispatch reads a committed run by key. A fingerprint is required for
// creation replays and omitted for authorized reconciliation reads.
func (r *RunsRepo) RunForDispatch(projectID, key, fingerprint string) (domain.Run, error) {
	var dispatch RunDispatch
	err := r.DB.Where("project_id = ? AND dispatch_key = ?", projectID, key).Take(&dispatch).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.Run{}, ErrRunDispatchNotFound
	}
	if err != nil {
		return domain.Run{}, err
	}
	if dispatch.RunID == "" {
		return domain.Run{}, ErrRunDispatchSealed
	}
	if fingerprint != "" && fingerprint != dispatch.Fingerprint {
		return domain.Run{}, ErrRunDispatchConflict
	}
	run, err := r.RunWithNodes(dispatch.RunID)
	if err == nil && run.ID == "" {
		return domain.Run{}, ErrRunDispatchDeleted
	}
	return run, err
}

// SealRunDispatch competes for the same unique key as creation. The empty
// run ID is durable evidence that no execution can be created for this key.
func (r *RunsRepo) SealRunDispatch(projectID, key string) (domain.Run, error) {
	err := r.DB.Create(&RunDispatch{ProjectID: projectID, DispatchKey: key}).Error
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return r.RunForDispatch(projectID, key, "")
	}
	if err != nil {
		return domain.Run{}, err
	}
	return domain.Run{}, ErrRunDispatchSealed
}

// CreateDispatchedRun makes the key and the run visible in one commit. Only
// the caller that creates the row may publish or execute it.
func (r *RunsRepo) CreateDispatchedRun(run domain.Run, dispatch RunDispatch) (domain.Run, bool, error) {
	run.UpdatedAt = time.Now().UTC()
	run.Revision++
	dispatch.RunID = run.ID
	err := r.writeRunWithDispatch(run, &dispatch)
	if errors.Is(err, errRunDispatchExists) {
		existing, err := r.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
		return existing, false, err
	}
	return run, err == nil, err
}
