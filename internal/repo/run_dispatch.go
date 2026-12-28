// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"

	"gorm.io/gorm"
)

var errRunDispatchExists = errors.New("dispatch key already exists")

var (
	_ runstore.DispatchRegistry       = (*RunsRepo)(nil)
	_ runstore.Lifecycle              = (*RunsRepo)(nil)
	_ runstore.KeyedDispatchLifecycle = (*RunsRepo)(nil)
)

// runDispatchRow binds a project-scoped request to its SQL run row. An empty
// run ID marks a sealed key. This model is private to the SQL adapter.
type runDispatchRow struct {
	ProjectID   string    `gorm:"size:64;primaryKey;not null"`
	DispatchKey string    `gorm:"size:128;primaryKey;not null"`
	Fingerprint string    `gorm:"size:64;not null"`
	RunID       string    `gorm:"size:64;not null;index:idx_run_dispatch_run"`
	CreatedAt   time.Time `gorm:"precision:3;not null"`
}

func (runDispatchRow) TableName() string { return "run_dispatch_keys" }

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
		var association runDispatchRow
		err := tx.Select("run_id").Where("run_id = ?", runID).Take(&association).Error
		if err == nil {
			return runstore.ErrRunDispatchClosed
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
	var dispatch runDispatchRow
	err := r.DB.Where("project_id = ? AND dispatch_key = ?", projectID, key).Take(&dispatch).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.Run{}, runstore.ErrRunDispatchNotFound
	}
	if err != nil {
		return domain.Run{}, err
	}
	if dispatch.RunID == "" {
		return domain.Run{}, runstore.ErrRunDispatchSealed
	}
	if fingerprint != "" && fingerprint != dispatch.Fingerprint {
		return domain.Run{}, runstore.ErrRunDispatchConflict
	}
	run, err := r.RunWithNodes(dispatch.RunID)
	if err == nil && run.ID == "" {
		return domain.Run{}, runstore.ErrRunDispatchDeleted
	}
	return run, err
}

// SealRunDispatch competes for the same unique key as creation. The empty
// run ID is durable evidence that no execution can be created for this key.
func (r *RunsRepo) SealRunDispatch(projectID, key string) (domain.Run, error) {
	err := r.DB.Create(&runDispatchRow{ProjectID: projectID, DispatchKey: key}).Error
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return r.RunForDispatch(projectID, key, "")
	}
	if err != nil {
		return domain.Run{}, err
	}
	return domain.Run{}, runstore.ErrRunDispatchSealed
}

// CreateDispatchedRun makes the key and the run visible in one commit. Only
// the caller that creates the row may publish or execute it.
func (r *RunsRepo) CreateDispatchedRun(run domain.Run, dispatch runstore.Dispatch) (domain.Run, bool, error) {
	return r.CreateDispatchedRunContext(context.Background(), run, dispatch)
}

// SQL also supports unkeyed execution and flexible Runner selection.
func (r *RunsRepo) RequiresDispatchKey() bool {
	return r.scyllaMySQLRuntime != nil && !r.scyllaMySQLRuntime.combined
}

func (r *RunsRepo) CreateDispatchedRunContext(ctx context.Context, run domain.Run, dispatch runstore.Dispatch) (domain.Run, bool, error) {
	var timing *sqlDispatchTiming
	if observe := runstore.DispatchTimingObserver(ctx); observe != nil {
		timing = &sqlDispatchTiming{elapsed: make(map[string]time.Duration)}
		started := time.Now()
		defer func() {
			observe("command", time.Since(started))
			for stage, elapsed := range timing.elapsed {
				observe(stage, elapsed)
			}
		}()
	}
	run.UpdatedAt = time.Now().UTC()
	run.Revision++
	entry := runDispatchRow{
		ProjectID: dispatch.ProjectID, DispatchKey: dispatch.DispatchKey, Fingerprint: dispatch.Fingerprint, RunID: run.ID,
	}
	if native := r.nativeFamilyAPI; native != nil &&
		(native.proof.ProjectID != entry.ProjectID || native.proof.ProjectID != run.ExecutionContext.ProjectID) {
		return domain.Run{}, false, executionstorage.ErrMongoMySQLNativeFamilyAPIAuthority
	}
	if scope := r.scyllaMySQLRuntime; scope != nil {
		if scope.historicalRun(run.ID) || !scope.combined && (!scope.api || scope.project != entry.ProjectID || scope.project != run.ExecutionContext.ProjectID) {
			return domain.Run{}, false, executionstorage.ErrScyllaMySQLRuntimeAuthority
		}
	}
	if r.isMySQL() && !r.RequiresDispatchKey() {
		if scope, snapshotBytes := mysqlDispatchBatchScope(run, entry); snapshotBytes > 0 {
			request := &mysqlDispatchRequest{run: run, entry: entry, snapshotBytes: snapshotBytes, timing: timing,
				done: make(chan mysqlDispatchOutcome, 1)}
			if out, submitted := r.mysqlDispatch.submit(scope, request, r.executeMySQLDispatchGroup); submitted {
				return out.run, out.created, out.err
			}
		}
	}
	return r.createSQLDispatch(run, entry, timing)
}

func (r *RunsRepo) createSQLDispatch(run domain.Run, entry runDispatchRow, timing *sqlDispatchTiming) (domain.Run, bool, error) {
	err := r.writeRunWithDispatch(run, &entry, timing)
	if errors.Is(err, errRunDispatchExists) {
		existing, err := r.RunForDispatch(entry.ProjectID, entry.DispatchKey, entry.Fingerprint)
		return existing, false, err
	}
	return run, err == nil, err
}

// sqlDispatchTiming sums measurements across any attempts of a single dispatch.
type sqlDispatchTiming struct {
	elapsed map[string]time.Duration
}

func (t *sqlDispatchTiming) start() time.Time {
	if t == nil {
		return time.Time{}
	}
	return time.Now()
}

func (t *sqlDispatchTiming) record(stage string, from time.Time) {
	if t != nil {
		t.elapsed[stage] += time.Since(from)
	}
}
