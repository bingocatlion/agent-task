// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
)

func isMySQLMigrationCutoverAction(action string) bool {
	switch executionstorage.MySQLPostgresCutoverAction(action) {
	case executionstorage.PrepareMySQLPostgresCutover, executionstorage.ActivateMySQLPostgresCutover, executionstorage.AbortMySQLPostgresCutover:
		return true
	default:
		return false
	}
}

func (db executionDatabase) writeMySQLPostgresCutover(ctx context.Context, action string, out io.Writer) error {
	if err := db.validateMySQLMigrationProject(action); err != nil {
		return err
	}
	intent := executionstorage.MySQLPostgresCutover{
		MySQLPostgresMigrationBatch: executionstorage.MySQLPostgresMigrationBatch{
			ProjectID: db.migrationProject, BatchID: db.migrationBatch, SourceSHA256: db.migrationSourceSHA,
		},
		RuntimeRole: db.cutoverRuntimeRole,
	}
	if err := intent.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(db.postgresCutover) == "" {
		return errors.New("migration cutover requires separate PostgreSQL credentials via MANTIS_EXECUTION_POSTGRES_CUTOVER_DSN")
	}
	target, err := executionstorage.ConnectPostgres(ctx, db.postgresCutover)
	if err != nil {
		return err
	}
	defer target.Close()
	openSource := func(ctx context.Context) (*sql.DB, error) {
		return db.openMySQLMigrationSource(ctx, action)
	}
	receipt, err := executionstorage.ApplyMySQLPostgresCutover(
		ctx, target, executionstorage.MySQLPostgresCutoverAction(action), intent, openSource, repo.CheckPostgresExecutionCatalog,
	)
	if err != nil {
		return sanitizeMySQLPostgresMigrationError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}
