// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

func (db executionDatabase) writeMySQLPostgresMigrationPlan(ctx context.Context, out io.Writer) error {
	if err := db.validateMySQLMigrationProject(migrationPlanAction); err != nil {
		return err
	}
	if strings.TrimSpace(db.postgres) == "" {
		return errors.New("migration-plan requires a PostgreSQL target via MANTIS_EXECUTION_POSTGRES_DSN")
	}
	source, err := executionstorage.ConnectMySQL(ctx, db.mysql, false)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.New("migration-plan could not connect to the MySQL source; check the source DSN and read permissions")
	}
	defer source.Close()
	target, err := executionstorage.ConnectPostgres(ctx, db.postgres)
	if err != nil {
		return err
	}
	defer target.Close()
	plan, err := executionstorage.PlanMySQLFrozenProjectInPostgres(ctx, source, target, db.migrationProject, repo.CheckPostgresExecutionCatalog)
	if err != nil {
		// Database errors can contain submitted values. The error codes suffice
		// to diagnose a database failure without disclosing connection or row data.
		var mysqlErr *mysql.MySQLError
		var postgresErr *pgconn.PgError
		switch {
		case errors.As(err, &mysqlErr):
			return fmt.Errorf("migration-plan MySQL source check failed (error %d)", mysqlErr.Number)
		case errors.As(err, &postgresErr):
			return fmt.Errorf("migration-plan PostgreSQL target check failed (SQLSTATE %s)", postgresErr.Code)
		default:
			return err
		}
	}
	return writeExecutionMigrationReport(out, migrationPlanAction, plan)
}
