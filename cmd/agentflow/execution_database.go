// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
)

type executionDatabase struct {
	driver                    string
	sqlite                    string
	mysql                     string
	migrationProject          string
	migrationBatch            string
	migrationSourceSHA        string
	postgres                  string
	postgresMigration         string
	postgresStaging           string
	postgresCutover           string
	postgresReverse           string
	cutoverRuntimeRole        string
	reverseSourceSHA          string
	reverseCandidate          executionstorage.MySQLReverseCandidate
	mysqlReverseWriter        string
	mysqlReverseReader        string
	mysqlReverseSource        string
	mysqlReverseHandoff       string
	reverseHandoffAccount     string
	reverseRuntimeAccount     string
	reverseVerifiedReceiptSHA string
	mysqlReverseRuntimeDSN    string
	mysqlReverseRuntimeIntent executionstorage.MySQLReverseRuntimeIntent
	scyllaMySQLRuntime        scyllaMySQLRuntimeSettings
	mongoOfflineMigration     mysqlMongoMigrationFlags
	mongoURI                  string
	mongoMigrationURI         string
	mongoDatabase             string
}

func executionSetting(override, env, fallback string) string {
	if value := strings.TrimSpace(override); value != "" {
		return value
	}
	if value := strings.TrimSpace(os.Getenv(env)); value != "" {
		return value
	}
	return fallback
}

func (db executionDatabase) open(ctx context.Context) (*repo.Store, error) {
	if db.scyllaMySQLRuntime.configured() {
		if db.driver != "mysql" || db.mysql != "" || db.reverseRuntimeConfigured() || strings.TrimSpace(os.Getenv("AGENTFLOW_MYSQL_DSN")) != "" {
			return nil, errors.New("ScyllaDB return runtime requires MySQL with its dedicated runtime DSN and no other MySQL runtime credentials")
		}
		return db.scyllaMySQLRuntime.open(ctx)
	}
	switch db.driver {
	case "mysql":
		if !db.reverseRuntimeConfigured() {
			return repo.OpenMySQLExecutionForStartup(ctx, db.mysql, nil)
		}
		if db.mysqlReverseRuntimeDSN == "" || db.mysql != "" {
			return nil, errors.New("MySQL reverse runtime requires MANTIS_EXECUTION_MYSQL_REVERSE_RUNTIME_DSN; remove -mysql-dsn")
		}
		if err := db.mysqlReverseRuntimeIntent.Validate(); err != nil {
			return nil, err
		}
		return repo.OpenMySQLExecutionForStartup(ctx, db.mysqlReverseRuntimeDSN, &db.mysqlReverseRuntimeIntent)
	case "sqlite":
		return repo.OpenSQLite(ctx, db.sqlite)
	case "postgres":
		return repo.OpenPostgresExecution(ctx, db.postgres)
	default:
		return nil, fmt.Errorf("unsupported execution database driver %q", db.driver)
	}
}

func (db executionDatabase) reverseRuntimeConfigured() bool {
	return db.mysqlReverseRuntimeDSN != "" || db.mysqlReverseRuntimeIntent.CandidateIdentitySHA256 != "" ||
		db.mysqlReverseRuntimeIntent.AuthorizationSHA256 != ""
}

func (db executionDatabase) administer(ctx context.Context, action string, out io.Writer) error {
	if action == verifyScyllaCutoverFamilyArchive || action == planScyllaCutoverFamilyMySQL || action == planScyllaCutoverOrdinaryMySQL ||
		action == planScyllaCutoverExecutionMySQL {
		return processLocalScyllaCutoverFamilyArchive(db.driver, action, out)
	}
	if action == verifyScyllaCutoverFamilyMySQLACL || action == verifyScyllaCutoverExecutionMySQLACL {
		return db.verifyScyllaCutoverMySQLAuthority(ctx, action, out)
	}
	if action == installScyllaCutoverBusinessDomains || action == verifyScyllaCutoverBusinessDomains ||
		action == installScyllaCutoverBusinessScope || action == verifyScyllaCutoverBusinessScope ||
		action == installScyllaCutoverInsight || action == verifyScyllaCutoverInsight ||
		action == installScyllaCutoverNativeReport || action == verifyScyllaCutoverNativeReport ||
		action == installScyllaCutoverRunFamily || action == verifyScyllaCutoverRunFamily || action == planScyllaCutoverFamilyReturn ||
		action == planScyllaCutoverExecutionReturn || action == archiveScyllaCutoverExecutionReturn ||
		action == archiveScyllaCutoverFamilyReturn || action == sealScyllaCutoverFamilyReturn || action == verifyScyllaCutoverFamilyFence ||
		isScyllaCutoverFamilyMySQLTargetAction(action) {
		return db.writeScyllaCutoverBusinessDomains(ctx, action, out)
	}
	if isMySQLMongoMigrationAction(action) {
		return db.writeMySQLMongoMigration(ctx, action, out)
	}
	if action == migrationReversePlanAction {
		return db.writePostgresMySQLReversePlan(ctx, out)
	}
	if isMigrationReverseCandidateAction(action) {
		return db.writePostgresMySQLReverseCandidate(ctx, action, out)
	}
	if isMigrationReverseHandoffAction(action) {
		return db.writeMySQLReverseHandoff(ctx, action, out)
	}
	if isMySQLMigrationCutoverAction(action) {
		return db.writeMySQLPostgresCutover(ctx, action, out)
	}
	if db.cutoverRuntimeRole != "" {
		return errors.New("-db-cutover-runtime-role requires a PostgreSQL migration cutover or reverse-plan action")
	}
	if isMySQLMigrationBatchAction(action) {
		return db.writeMySQLPostgresMigrationBatch(ctx, action, out)
	}
	if db.migrationBatch != "" || db.migrationSourceSHA != "" {
		return errors.New("-db-migration-batch and -db-migration-source-sha256 require -db-action migration-stage or migration-verify or a migration cutover action")
	}
	if action == migrationPlanAction {
		return db.writeMySQLPostgresMigrationPlan(ctx, out)
	}
	if isMySQLMigrationAction(action) {
		return db.writeMySQLMigrationReport(ctx, action, out)
	}
	if db.migrationProject != "" {
		return errors.New("-db-project requires a MySQL migration -db-action")
	}
	var status executionstorage.Audit
	var err error
	switch db.driver {
	case "mysql":
		status, err = db.administerMySQL(ctx, action)
	case "sqlite":
		status, err = db.administerSQLite(ctx, action)
	case "postgres":
		status, err = db.administerPostgres(ctx, action)
	case "mongodb":
		status, err = db.administerMongoDB(ctx, action)
	case "scylladb":
		status, err = administerScyllaDB(ctx, action)
	default:
		return fmt.Errorf("unsupported execution database driver %q", db.driver)
	}
	writeErr := json.NewEncoder(out).Encode(status)
	return errors.Join(err, writeErr)
}

func (db executionDatabase) administerPostgres(ctx context.Context, action string) (executionstorage.Audit, error) {
	if action != "status" && action != "init" && action != "upgrade" {
		return executionstorage.Audit{}, fmt.Errorf("unknown execution database action %q", action)
	}
	dsn := db.postgres
	if action != "status" {
		dsn = db.postgresMigration
	}
	connection, err := executionstorage.ConnectPostgres(ctx, dsn)
	if err != nil {
		return executionstorage.Audit{Service: "execution", Driver: "postgres"}, err
	}
	defer connection.Close()
	if action == "status" {
		return executionstorage.AuditPostgres(ctx, connection, repo.CheckPostgresExecutionRuntime)
	}
	return executionstorage.ApplyPostgres(ctx, connection, action == "init", repo.CheckPostgresExecutionCatalog)
}

func (db executionDatabase) administerSQLite(ctx context.Context, action string) (executionstorage.Audit, error) {
	switch action {
	case "status":
		return executionstorage.AuditSQLite(ctx, db.sqlite)
	case "init", "upgrade":
		if action == "upgrade" {
			if _, err := os.Stat(db.sqlite); err != nil {
				return executionstorage.Audit{}, fmt.Errorf("execution upgrade requires an existing SQLite file: %w", err)
			}
		}
		return executionstorage.MigrateSQLite(ctx, db.sqlite)
	default:
		return executionstorage.Audit{}, fmt.Errorf("unknown execution database action %q", action)
	}
}

func (db executionDatabase) administerMySQL(ctx context.Context, action string) (executionstorage.Audit, error) {
	if action != "status" && action != "init" && action != "upgrade" {
		return executionstorage.Audit{}, fmt.Errorf("unknown execution database action %q", action)
	}
	connection, err := executionstorage.ConnectMySQL(ctx, db.mysql, action != "status")
	if err != nil {
		return executionstorage.Audit{Service: "execution", Driver: "mysql"}, err
	}
	defer connection.Close()
	var audit executionstorage.Audit
	if action == "status" {
		audit, err = executionstorage.AuditMySQL(ctx, connection)
	} else {
		audit, err = executionstorage.ApplyMySQL(ctx, connection, action == "init", repo.PrepareMySQLExecution)
	}
	if err == nil && len(audit.Pending) == 0 {
		err = repo.CheckMySQLExecutionCatalog(ctx, connection)
	}
	return audit, err
}
