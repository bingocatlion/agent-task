// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"database/sql"
	"io"
	"os"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"
)

const (
	migrationScyllaRestoreCatalog   = "migration-scylladb-return-restore-catalog"
	migrationScyllaRestoreApply     = "migration-scylladb-return-restore-project"
	migrationScyllaRestoreVerify    = "migration-scylladb-return-restore-verify"
	migrationScyllaRecommissionPlan = "migration-scylladb-return-recommission-plan"
	scyllaRecommissionRoleFlag      = "db-scylladb-return-recommission-role"
	scyllaVerifiedRestoreFlag       = "db-scylladb-return-verified-restore-sha256"
	scyllaRestoreRoleFlag           = "db-scylladb-return-restorer"
	scyllaRestoreAuditFlag          = "db-scylladb-return-post-write-audit-sha256"
	scyllaRestorePasswordEnv        = "MANTIS_EXECUTION_SCYLLADB_RETURN_RESTORER_PASSWORD"
)

func isScyllaRestoreAction(action string) bool {
	switch action {
	case migrationScyllaRestoreCatalog, migrationScyllaRestoreApply, migrationScyllaRestoreVerify, migrationScyllaRecommissionPlan:
		return true
	default:
		return false
	}
}

func writeScyllaRestore(ctx context.Context, action string, handoff scylladb.MySQLScyllaHandoffIntent,
	ret executionstorage.ScyllaMySQLReturnIntent, settings scyllaReturnFlags, target *sql.DB, out io.Writer,
) error {
	intent := scylladb.MySQLScyllaProjectRestoreIntent{Return: ret, AuthorizationSHA256: settings.authorization,
		AuditSHA256: settings.restoreAudit, Restorer: settings.restorer}
	cfg, err := executionScyllaConfig(true)
	if err != nil {
		return err
	}
	original, err := openMySQLScyllaSource(ctx)
	if err != nil {
		return err
	}
	defer original.Close()
	switch action {
	case migrationScyllaRecommissionPlan:
		plan, err := scylladb.PlanMySQLScyllaWorkerRecommission(ctx, mysqlScyllaCandidateConfig(cfg), os.Getenv(scyllaReturnAuditorPasswordEnv),
			original, target, handoff, intent, settings.recommissionRole, settings.verifiedRestore)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, plan)
	case migrationScyllaRestoreCatalog:
		receipt, err := scylladb.InstallMySQLScyllaProjectRestoreCatalog(ctx, mysqlScyllaCandidateConfig(cfg), original, target, handoff, intent)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	apply := action == migrationScyllaRestoreApply
	var restorerPassword string
	if apply {
		restorerPassword = os.Getenv(scyllaRestorePasswordEnv)
	}
	receipt, err := scylladb.RestoreMySQLScyllaProject(ctx, mysqlScyllaCandidateConfig(cfg), os.Getenv(scyllaReturnAuditorPasswordEnv),
		restorerPassword, original, target, handoff, intent, apply)
	if err != nil {
		return sanitizeMySQLScyllaError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}
