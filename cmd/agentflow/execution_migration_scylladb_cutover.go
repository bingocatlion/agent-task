// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"agentflow/internal/runstore/scylladb"
)

const (
	migrationScyllaCutoverPlan       = "migration-scylladb-return-cutover-plan"
	migrationScyllaCutoverCatalog    = "migration-scylladb-return-cutover-catalog"
	migrationScyllaCutoverAuthorize  = "migration-scylladb-return-cutover-authorize"
	migrationScyllaCutoverVerify     = "migration-scylladb-return-cutover-verify"
	scyllaCutoverAPIRoleFlag         = "db-scylladb-cutover-api-role"
	scyllaCutoverWorkerRoleFlag      = "db-scylladb-cutover-worker-role"
	scyllaCutoverPlanFlag            = "db-scylladb-cutover-verified-plan-sha256"
	scyllaCutoverInstalledFlag       = "db-scylladb-cutover-verified-install-sha256"
	scyllaCutoverDecisionRoleFlag    = "db-scylladb-cutover-decision-role"
	scyllaCutoverDecisionPasswordEnv = "MANTIS_EXECUTION_SCYLLADB_RETURN_CUTOVER_DECISION_PASSWORD"
)

func isScyllaCutoverAction(action string) bool {
	switch action {
	case migrationScyllaCutoverPlan, migrationScyllaCutoverCatalog, migrationScyllaCutoverAuthorize, migrationScyllaCutoverVerify:
		return true
	default:
		return false
	}
}

func isScyllaCutoverFlag(action, name string) bool {
	switch name {
	case "db-driver", "db-action", scyllaCutoverAPIRoleFlag, scyllaCutoverWorkerRoleFlag:
		return true
	case scyllaCutoverPlanFlag:
		return action != migrationScyllaCutoverPlan
	case scyllaCutoverInstalledFlag, scyllaCutoverDecisionRoleFlag:
		return action == migrationScyllaCutoverAuthorize || action == migrationScyllaCutoverVerify
	default:
		return false
	}
}

func writeMySQLScyllaCutoverPlan(ctx context.Context, driver, apiRole, workerRole string, out io.Writer) error {
	const action = migrationScyllaCutoverPlan
	if driver != "scylladb" {
		return fmt.Errorf("%s requires -db-driver scylladb", action)
	}
	if strings.TrimSpace(apiRole) == "" || strings.TrimSpace(workerRole) == "" || strings.EqualFold(apiRole, workerRole) {
		return fmt.Errorf("%s requires distinct -%s and -%s", action, scyllaCutoverAPIRoleFlag, scyllaCutoverWorkerRoleFlag)
	}
	cfg, err := executionScyllaConfig(false)
	if err != nil {
		return err
	}
	if err := validateScyllaRecommissionWorker(cfg); err != nil {
		return err
	}
	workload, err := scyllaRecommissionWorkerWorkload()
	if err != nil {
		return err
	}
	original, err := openMySQLScyllaSource(ctx)
	if err != nil {
		return err
	}
	defer original.Close()
	returned, err := connectReverseMySQL(ctx, action, reverseMySQLReaderEnv, strings.TrimSpace(os.Getenv(reverseMySQLReaderEnv)))
	if err != nil {
		return err
	}
	defer returned.Close()
	plan, err := scylladb.PlanMySQLScyllaCutover(ctx, mysqlScyllaCandidateWithoutPassword(cfg),
		os.Getenv(scyllaRecommissionWorkerEnv+"AUDITOR_USERNAME"), os.Getenv(scyllaReturnAuditorPasswordEnv), os.Getenv(scyllaRecommissionWorkerPasswordEnv),
		original, returned, os.Getenv(scyllaRecommissionWorkerEnv+"AUTHORIZATION_SHA256"), apiRole, workerRole, workload)
	if err != nil {
		return sanitizeMySQLScyllaError(action, err)
	}
	return writeExecutionMigrationReport(out, action, plan)
}

func writeMySQLScyllaCutoverMaintenance(ctx context.Context, driver, action string, settings *mysqlScyllaMigrationFlags, out io.Writer) error {
	if driver != "scylladb" {
		return fmt.Errorf("%s requires -db-driver scylladb", action)
	}
	if strings.TrimSpace(settings.cutoverAPI) == "" || strings.TrimSpace(settings.cutoverWorker) == "" || strings.EqualFold(settings.cutoverAPI, settings.cutoverWorker) {
		return fmt.Errorf("%s requires distinct -%s and -%s", action, scyllaCutoverAPIRoleFlag, scyllaCutoverWorkerRoleFlag)
	}
	validSHA := func(value string) bool { return len(value) == 64 && strings.Trim(value, "0123456789abcdef") == "" }
	if !validSHA(settings.cutoverPlan) {
		return fmt.Errorf("%s requires -%s", action, scyllaCutoverPlanFlag)
	}
	isCatalog := action == migrationScyllaCutoverCatalog
	if !isCatalog && (!validSHA(settings.cutoverInstalled) || strings.TrimSpace(settings.cutoverDecisionRole) == "") {
		return fmt.Errorf("%s requires -%s and -%s", action, scyllaCutoverInstalledFlag, scyllaCutoverDecisionRoleFlag)
	}
	decisionSHA := os.Getenv(scyllaRecommissionWorkerEnv + "AUTHORIZATION_SHA256")
	auditorRole := os.Getenv(scyllaRecommissionWorkerEnv + "AUDITOR_USERNAME")
	auditorPassword := os.Getenv(scyllaReturnAuditorPasswordEnv)
	if !validSHA(decisionSHA) || auditorRole == "" || auditorPassword == "" {
		return fmt.Errorf("%s requires the exact v28 authorization SHA-256 and the dedicated cutover auditor credentials", action)
	}
	cfg, err := executionScyllaConfig(false)
	if err != nil {
		return err
	}
	if cfg.Username != "" || cfg.Password != "" || os.Getenv(scyllaRecommissionWorkerPasswordEnv) != "" {
		return fmt.Errorf("%s requires separate maintenance credentials without a running API or commissioned Worker login", action)
	}
	candidate := mysqlScyllaCandidateWithoutPassword(cfg)
	adminPassword := os.Getenv(scyllaOfflineEnv + "ADMIN_PASSWORD")
	decisionPassword := os.Getenv(scyllaCutoverDecisionPasswordEnv)
	if isCatalog != (adminPassword != "") || (action == migrationScyllaCutoverAuthorize) != (decisionPassword != "") {
		return fmt.Errorf("%s requires only the credential for its exact maintenance phase", action)
	}
	candidate.Administrator.Password = adminPassword
	workload, err := scyllaRecommissionWorkerWorkload()
	if err != nil {
		return err
	}
	original, err := openMySQLScyllaSource(ctx)
	if err != nil {
		return err
	}
	defer original.Close()
	returned, err := connectReverseMySQL(ctx, action, reverseMySQLReaderEnv, strings.TrimSpace(os.Getenv(reverseMySQLReaderEnv)))
	if err != nil {
		return err
	}
	defer returned.Close()
	intent := scylladb.MySQLScyllaCutoverIntent{VerifiedDecisionSHA256: decisionSHA, VerifiedPlanSHA256: settings.cutoverPlan,
		APIRole: settings.cutoverAPI, WorkerRole: settings.cutoverWorker, Workload: workload}
	if isCatalog {
		receipt, err := scylladb.InstallMySQLScyllaCutoverCatalog(ctx, candidate, auditorRole, auditorPassword, original, returned, intent)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	receipt, err := scylladb.DecideMySQLScyllaCutover(ctx, candidate, auditorRole, auditorPassword, original, returned, intent,
		settings.cutoverInstalled, settings.cutoverDecisionRole, decisionPassword)
	if err != nil {
		return sanitizeMySQLScyllaError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}
