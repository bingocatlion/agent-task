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

const (
	migrationReverseStageAction  = "migration-reverse-stage"
	migrationReverseVerifyAction = "migration-reverse-verify"
	reverseMySQLWriterEnv        = "MANTIS_EXECUTION_MYSQL_REVERSE_STAGING_DSN"
	reverseMySQLReaderEnv        = "MANTIS_EXECUTION_MYSQL_REVERSE_VERIFY_DSN"
	reverseMySQLSourceEnv        = "MANTIS_EXECUTION_MYSQL_REVERSE_ORIGINAL_DSN"
	reverseMySQLHandoffEnv       = "MANTIS_EXECUTION_MYSQL_REVERSE_HANDOFF_DSN"
)

func isMigrationReverseCandidateAction(action string) bool {
	return action == migrationReverseStageAction || action == migrationReverseVerifyAction
}

func isMigrationReverseHandoffAction(action string) bool {
	switch executionstorage.MySQLReverseHandoffAction(action) {
	case executionstorage.AuthorizeMySQLReverseHandoff, executionstorage.AbortMySQLReverseHandoff:
		return true
	default:
		return false
	}
}

func (db executionDatabase) reverseCandidateIntent() executionstorage.MySQLReverseCandidateIntent {
	return executionstorage.MySQLReverseCandidateIntent{
		Candidate: db.reverseCandidate,
		Forward: executionstorage.MySQLPostgresCutover{
			MySQLPostgresMigrationBatch: executionstorage.MySQLPostgresMigrationBatch{
				ProjectID: db.migrationProject, BatchID: db.migrationBatch, SourceSHA256: db.migrationSourceSHA,
			},
			RuntimeRole: db.cutoverRuntimeRole,
		},
		ReverseSHA256: db.reverseSourceSHA,
	}
}

func (db executionDatabase) writePostgresMySQLReverseCandidate(ctx context.Context, action string, out io.Writer) error {
	if db.driver != "postgres" {
		return fmt.Errorf("%s requires -db-driver postgres", action)
	}
	if db.mysql != "" {
		return fmt.Errorf("%s requires role-specific environment credentials; remove -mysql-dsn", action)
	}
	intent := db.reverseCandidateIntent()
	if err := intent.Validate(); err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}

	candidateSetting, candidateDSN := reverseMySQLReaderEnv, db.mysqlReverseReader
	if action == migrationReverseStageAction {
		candidateSetting, candidateDSN = reverseMySQLWriterEnv, db.mysqlReverseWriter
	}
	candidate, err := connectReverseMySQL(ctx, action, candidateSetting, candidateDSN)
	if err != nil {
		return err
	}
	defer candidate.Close()
	var receipt executionstorage.MySQLReverseCandidateReceipt
	if action == migrationReverseVerifyAction {
		receipt, err = executionstorage.VerifyMySQLReverseCandidate(ctx, candidate, intent)
	} else {
		openPostgres, openOriginal := db.reverseSourceOpeners(action)
		receipt, err = executionstorage.StagePostgresMySQLReverseCandidateFromSources(ctx, candidate, intent,
			openPostgres, openOriginal, repo.CheckPostgresExecutionCatalog)
	}
	if err != nil {
		return sanitizeReverseCandidateCommandError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func (db executionDatabase) writeMySQLReverseHandoff(ctx context.Context, action string, out io.Writer) error {
	if db.driver != "postgres" {
		return fmt.Errorf("%s requires -db-driver postgres", action)
	}
	if db.mysql != "" {
		return fmt.Errorf("%s requires role-specific environment credentials; remove -mysql-dsn", action)
	}
	intent := executionstorage.MySQLReverseHandoffIntent{
		Stage: db.reverseCandidateIntent(), VerifiedStageSHA256: db.reverseVerifiedReceiptSHA,
		OperatorAccount: db.reverseHandoffAccount, RuntimeAccount: db.reverseRuntimeAccount,
	}
	if err := intent.Validate(); err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	candidate, err := connectReverseMySQL(ctx, action, reverseMySQLHandoffEnv, db.mysqlReverseHandoff)
	if err != nil {
		return err
	}
	defer candidate.Close()
	openPostgres, openOriginal := db.reverseSourceOpeners(action)
	receipt, err := executionstorage.ApplyMySQLReverseHandoff(ctx, candidate, executionstorage.MySQLReverseHandoffAction(action),
		intent, openPostgres, openOriginal, repo.CheckPostgresExecutionCatalog)
	if err != nil {
		return sanitizeReverseCandidateCommandError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func (db executionDatabase) reverseSourceOpeners(action string) (func(context.Context) (*sql.DB, error), func(context.Context) (*sql.DB, error)) {
	openPostgres := func(ctx context.Context) (*sql.DB, error) {
		if strings.TrimSpace(db.postgresReverse) == "" {
			return nil, fmt.Errorf("a new %s requires PostgreSQL export credentials via MANTIS_EXECUTION_POSTGRES_REVERSE_DSN", action)
		}
		return executionstorage.ConnectPostgres(ctx, db.postgresReverse)
	}
	openOriginal := func(ctx context.Context) (*sql.DB, error) {
		return connectReverseMySQL(ctx, action, reverseMySQLSourceEnv, db.mysqlReverseSource)
	}
	return openPostgres, openOriginal
}

func connectReverseMySQL(ctx context.Context, action, setting, dsn string) (*sql.DB, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("%s requires dedicated MySQL credentials via %s", action, setting)
	}
	conn, err := executionstorage.ConnectMySQL(ctx, dsn, false)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%s could not connect to MySQL; check %s and the operation account", action, setting)
	}
	return conn, nil
}

func sanitizeReverseCandidateCommandError(action string, err error) error {
	var postgresErr *pgconn.PgError
	if errors.As(err, &postgresErr) {
		return fmt.Errorf("%s PostgreSQL export failed (SQLSTATE %s)", action, postgresErr.Code)
	}
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		return fmt.Errorf("%s MySQL reverse operation failed (error %d)", action, mysqlErr.Number)
	}
	return err
}
