// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"unicode/utf8"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"gorm.io/gorm"
)

type scyllaMySQLRunScope struct {
	project     string
	authority   string
	api         bool
	combined    bool
	historical  []string
	historyJSON string
}

const scyllaMySQLHistoricalInlineRuns = 1024

const scyllaMySQLHistoricalJSONTable = `JSON_TABLE(?, '$[*]' COLUMNS (run_id VARCHAR(64) CHARACTER SET utf8mb4 PATH '$' ERROR ON EMPTY ERROR ON ERROR))`

func (scope *scyllaMySQLRunScope) checkHistoricalRoster(ctx context.Context, db *sql.DB) error {
	if len(scope.historical) <= scyllaMySQLHistoricalInlineRuns {
		return nil
	}
	encoded, err := json.Marshal(scope.historical)
	if err != nil {
		return executionstorage.ErrScyllaMySQLRuntimeAuthority
	}
	var count int
	// Verify the actual server's JSON scalar table and packet limits before
	// exposing a runtime pool that would otherwise fail during maintenance.
	err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+scyllaMySQLHistoricalJSONTable+" AS historical", string(encoded)).Scan(&count)
	if err != nil || count != len(scope.historical) {
		return executionstorage.ErrScyllaMySQLRuntimeAuthority
	}
	scope.historyJSON = string(encoded)
	return nil
}

func scyllaMySQLHistoricalRunIDs(input executionstorage.ScyllaMySQLReverseCandidateInput) ([]string, error) {
	digest, counts, _, err := executionstorage.BindScyllaMySQLReverseStageRows(input.Proof, input.NativeSnapshotSHA256, input.Rows)
	if err != nil || digest != input.Proof.SourceSHA256 || counts["runs"] > executionstorage.ScyllaMySQLReverseMaxNativeRows {
		return nil, executionstorage.ErrScyllaMySQLRuntimeAuthority
	}
	ids := make([]string, 0, counts["runs"])
	for _, row := range input.Rows {
		if row.Table != "runs" {
			continue
		}
		index := slices.Index(row.Columns, "id")
		if index < 0 || index >= len(row.Values) {
			return nil, executionstorage.ErrScyllaMySQLRuntimeAuthority
		}
		id, valid := row.Values[index].(string)
		if !valid || id == "" || utf8.RuneCountInString(id) > 64 {
			return nil, executionstorage.ErrScyllaMySQLRuntimeAuthority
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, nil
}

func (r *RunsRepo) checkScyllaMySQLRunScope(run domain.Run) error {
	if scope := r.scyllaMySQLRuntime; scope != nil && (scope.historicalRun(run.ID) || !scope.combined && run.ExecutionContext.ProjectID != scope.project) {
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
	if !scope.combined {
		query = query.Where(`EXISTS (SELECT 1 FROM run_dispatch_keys d WHERE d.project_id = ? AND d.run_id = runs.id)`, scope.project)
	}
	if scope.historyJSON != "" {
		query = query.Where("CAST(runs.id AS BINARY) NOT IN (SELECT CAST(historical.run_id AS BINARY) FROM "+scyllaMySQLHistoricalJSONTable+" AS historical)", scope.historyJSON)
	} else if len(scope.historical) > 0 {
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
