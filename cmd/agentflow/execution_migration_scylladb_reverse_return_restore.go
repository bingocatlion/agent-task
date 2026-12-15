// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"
)

const (
	migrationScyllaRestoreCatalog         = "migration-scylladb-return-restore-catalog"
	migrationScyllaRestoreApply           = "migration-scylladb-return-restore-project"
	migrationScyllaRestoreVerify          = "migration-scylladb-return-restore-verify"
	migrationScyllaRecommissionPlan       = "migration-scylladb-return-recommission-plan"
	migrationScyllaRecommissionCatalog    = "migration-scylladb-return-recommission-catalog"
	migrationScyllaRecommissionAuthorize  = "migration-scylladb-return-recommission-authorize"
	migrationScyllaRecommissionVerify     = "migration-scylladb-return-recommission-verify"
	scyllaVerifiedRecommissionPlanFlag    = "db-scylladb-return-verified-recommission-plan-sha256"
	scyllaRecommissionDecisionRoleFlag    = "db-scylladb-return-recommission-decision-role"
	scyllaRecommissionDecisionPasswordEnv = "MANTIS_EXECUTION_SCYLLADB_RETURN_RECOMMISSION_DECISION_PASSWORD"
	scyllaRecommissionRoleFlag            = "db-scylladb-return-recommission-role"
	scyllaVerifiedRestoreFlag             = "db-scylladb-return-verified-restore-sha256"
	scyllaRestoreRoleFlag                 = "db-scylladb-return-restorer"
	scyllaRestoreAuditFlag                = "db-scylladb-return-post-write-audit-sha256"
	scyllaRestorePasswordEnv              = "MANTIS_EXECUTION_SCYLLADB_RETURN_RESTORER_PASSWORD"
)

func isScyllaRestoreAction(action string) bool {
	switch action {
	case migrationScyllaRestoreCatalog, migrationScyllaRestoreApply, migrationScyllaRestoreVerify:
		return true
	default:
		return isScyllaRecommissionAction(action)
	}
}

func isScyllaRecommissionAction(action string) bool {
	switch action {
	case migrationScyllaRecommissionPlan, migrationScyllaRecommissionCatalog, migrationScyllaRecommissionAuthorize, migrationScyllaRecommissionVerify:
		return true
	default:
		return false
	}
}

// Only authorize may supply a password. An empty password selects verification
// in the storage API, so never let a missing authorize credential fall through.
func (settings scyllaReturnFlags) validateRecommission(action string) (string, error) {
	if !isScyllaRecommissionAction(action) {
		return "", nil
	}
	if strings.TrimSpace(settings.recommissionRole) == "" || strings.TrimSpace(settings.verifiedRestore) == "" {
		return "", fmt.Errorf("%s requires -%s and -%s", action, scyllaRecommissionRoleFlag, scyllaVerifiedRestoreFlag)
	}
	if action == migrationScyllaRecommissionPlan {
		return "", nil
	}
	if strings.TrimSpace(settings.verifiedRecommissionPlan) == "" {
		return "", fmt.Errorf("%s requires -%s", action, scyllaVerifiedRecommissionPlanFlag)
	}
	if action == migrationScyllaRecommissionCatalog {
		return "", nil
	}
	if strings.TrimSpace(settings.decisionRole) == "" {
		return "", fmt.Errorf("%s requires -%s", action, scyllaRecommissionDecisionRoleFlag)
	}
	if action != migrationScyllaRecommissionAuthorize {
		return "", nil
	}
	password := os.Getenv(scyllaRecommissionDecisionPasswordEnv)
	if password == "" {
		return "", fmt.Errorf("%s requires %s", action, scyllaRecommissionDecisionPasswordEnv)
	}
	return password, nil
}

func writeScyllaRestore(ctx context.Context, action string, handoff scylladb.MySQLScyllaHandoffIntent,
	ret executionstorage.ScyllaMySQLReturnIntent, settings scyllaReturnFlags, decisionPassword string, target *sql.DB, out io.Writer,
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
	case migrationScyllaRecommissionCatalog, migrationScyllaRecommissionAuthorize, migrationScyllaRecommissionVerify:
		recommission := scylladb.MySQLScyllaWorkerRecommissionIntent{Restore: intent, NextWorkerRole: settings.recommissionRole,
			VerifiedRestoreSHA256: settings.verifiedRestore, VerifiedPlanSHA256: settings.verifiedRecommissionPlan}
		candidate := mysqlScyllaCandidateConfig(cfg)
		if action == migrationScyllaRecommissionCatalog {
			receipt, err := scylladb.InstallMySQLScyllaWorkerRecommissionCatalog(ctx, candidate, original, target, handoff, recommission)
			if err != nil {
				return sanitizeMySQLScyllaError(action, err)
			}
			return writeExecutionMigrationReport(out, action, receipt)
		}
		candidate.Administrator.Password = ""
		receipt, err := scylladb.DecideMySQLScyllaWorkerRecommission(ctx, candidate, os.Getenv(scyllaReturnAuditorPasswordEnv),
			original, target, handoff, recommission, settings.decisionRole, decisionPassword)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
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
