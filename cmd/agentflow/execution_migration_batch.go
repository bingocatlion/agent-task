// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

func (db executionDatabase) writeMySQLPostgresMigrationBatch(ctx context.Context, action string, out io.Writer) error {
	if err := db.validateMySQLMigrationProject(action); err != nil {
		return err
	}
	batch := executionstorage.MySQLPostgresMigrationBatch{
		ProjectID: db.migrationProject, BatchID: db.migrationBatch, SourceSHA256: db.migrationSourceSHA,
	}
	if err := batch.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(db.postgresStaging) == "" {
		return errors.New("migration batch requires PostgreSQL staging credentials via MANTIS_EXECUTION_POSTGRES_STAGING_DSN")
	}
	target, err := executionstorage.ConnectPostgres(ctx, db.postgresStaging)
	if err != nil {
		return err
	}
	defer target.Close()
	var receipt executionstorage.MySQLPostgresMigrationBatchReceipt
	if action == migrationVerifyAction {
		receipt, err = executionstorage.VerifyMySQLPostgresMigrationBatch(ctx, target, batch, repo.CheckPostgresExecutionCatalog)
	} else {
		openSource := func(ctx context.Context) (*sql.DB, error) {
			return db.openMySQLMigrationSource(ctx, action)
		}
		receipt, err = executionstorage.StageMySQLPostgresMigrationBatch(ctx, target, batch, openSource, repo.CheckPostgresExecutionCatalog)
	}
	if err != nil {
		return sanitizeMySQLPostgresMigrationError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func (db executionDatabase) openMySQLMigrationSource(ctx context.Context, action string) (*sql.DB, error) {
	source, err := executionstorage.ConnectMySQL(ctx, db.mysql, false)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%s could not connect to the MySQL source; check the source DSN and maintenance credentials", action)
	}
	return source, nil
}

func sanitizeMySQLPostgresMigrationError(action string, err error) error {
	var mysqlErr *mysql.MySQLError
	var postgresErr *pgconn.PgError
	switch {
	case errors.As(err, &mysqlErr):
		return fmt.Errorf("%s MySQL source check failed (error %d)", action, mysqlErr.Number)
	case errors.As(err, &postgresErr):
		return fmt.Errorf("%s PostgreSQL target check failed (SQLSTATE %s)", action, postgresErr.Code)
	default:
		return err
	}
}
