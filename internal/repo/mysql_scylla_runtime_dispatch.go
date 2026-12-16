// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"database/sql"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"gorm.io/gorm"
)

type scyllaMySQLRunScope struct {
	project   string
	authority string
	api       bool
}

func (r *RunsRepo) checkScyllaMySQLRunScope(run domain.Run) error {
	if scope := r.scyllaMySQLRuntime; scope != nil && run.ExecutionContext.ProjectID != scope.project {
		return executionstorage.ErrScyllaMySQLRuntimeAuthority
	}
	return nil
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
