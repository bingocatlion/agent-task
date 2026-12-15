// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"errors"
	"io"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
)

const migrationReversePlanAction = "migration-reverse-plan"

func (db executionDatabase) writePostgresMySQLReversePlan(ctx context.Context, out io.Writer) error {
	if db.driver != "postgres" {
		return errors.New("migration-reverse-plan requires -db-driver postgres")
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
	if strings.TrimSpace(db.postgresReverse) == "" {
		return errors.New("migration-reverse-plan requires independent PostgreSQL export credentials via MANTIS_EXECUTION_POSTGRES_REVERSE_DSN")
	}
	source, err := executionstorage.ConnectPostgres(ctx, db.postgresReverse)
	if err != nil {
		return err
	}
	defer source.Close()
	plan, err := executionstorage.PlanPostgresMySQLReverse(ctx, source, intent, repo.CheckPostgresExecutionCatalog)
	if err != nil {
		return sanitizeMySQLPostgresMigrationError(migrationReversePlanAction, err)
	}
	return writeExecutionMigrationReport(out, migrationReversePlanAction, plan)
}
