// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"database/sql"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"gorm.io/gorm"
)

type scyllaMySQLRunScope struct {
	project    string
	authority  string
	api        bool
	historical []string
}

func scyllaMySQLHistoricalRunIDs(input executionstorage.ScyllaMySQLReverseCandidateInput) ([]string, error) {
	digest, _, _, err := executionstorage.BindScyllaMySQLReverseStageRows(input.Proof, input.NativeSnapshotSHA256, input.Rows)
	if err != nil || digest != input.Proof.SourceSHA256 {
		return nil, executionstorage.ErrScyllaMySQLRuntimeAuthority
	}
	var ids []string
	for _, row := range input.Rows {
		if row.Table != "runs" {
			continue
		}
		index := slices.Index(row.Columns, "id")
		if index < 0 || index >= len(row.Values) {
			return nil, executionstorage.ErrScyllaMySQLRuntimeAuthority
		}
		id, valid := row.Values[index].(string)
		if !valid || id == "" {
			return nil, executionstorage.ErrScyllaMySQLRuntimeAuthority
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, nil
}

func (r *RunsRepo) checkScyllaMySQLRunScope(run domain.Run) error {
	if scope := r.scyllaMySQLRuntime; scope != nil && (run.ExecutionContext.ProjectID != scope.project || scope.historicalRun(run.ID)) {
		return executionstorage.ErrScyllaMySQLRuntimeAuthority
	}
	return nil
}

func (scope *scyllaMySQLRunScope) historicalRun(id string) bool {
	_, frozen := slices.BinarySearch(scope.historical, id)
	return frozen
}

// New ordinary Runs own a durable dispatch in the same transaction as their
// first snapshot. The independently sealed SQL 053 roster still takes
// precedence over a retained historical dispatch key.
func (r *RunsRepo) scyllaMySQLWritableRuns(query *gorm.DB) *gorm.DB {
	scope := r.scyllaMySQLRuntime
	if scope == nil {
		return query
	}
	query = query.Where(`EXISTS (SELECT 1 FROM run_dispatch_keys d WHERE d.project_id = ? AND d.run_id = runs.id)`, scope.project)
	if len(scope.historical) > 0 {
		query = query.Where("runs.id NOT IN ?", scope.historical)
	}
	return query
}

// ScyllaMySQLRuntimeRunWritable protects project-scoped control and workspace
// endpoints while leaving the corresponding historical read endpoints open.
func (r *RunsRepo) ScyllaMySQLRuntimeRunWritable(id string) bool {
	if r.scyllaMySQLRuntime == nil {
		return true
	}
	var count int64
	err := r.scyllaMySQLWritableRuns(r.DB.Model(&runRow{})).Where("runs.id = ?", id).Count(&count).Error
	return err == nil && count == 1
}

func (r *RunsRepo) recordScyllaMySQLRuntimeDispatch(tx *gorm.DB, dispatch *runDispatchRow) error {
	scope := r.scyllaMySQLRuntime
	if !scope.api || dispatch.ProjectID != scope.project {
		return executionstorage.ErrScyllaMySQLRuntimeAuthority
	}
	conn, ok := tx.Statement.ConnPool.(*sql.Tx)
	if !ok {
		return executionstorage.ErrScyllaMySQLRuntimeAuthority
	}
	return executionstorage.RecordScyllaMySQLRuntimeDispatch(tx.Statement.Context, conn, executionstorage.ScyllaMySQLRuntimeFirstDispatch{
		AuthoritySHA256: scope.authority, ProjectID: scope.project, DispatchKey: dispatch.DispatchKey,
		Fingerprint: dispatch.Fingerprint, RunID: dispatch.RunID,
	})
}
