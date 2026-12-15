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
	migrationScyllaCutoverPlan  = "migration-scylladb-return-cutover-plan"
	scyllaCutoverAPIRoleFlag    = "db-scylladb-cutover-api-role"
	scyllaCutoverWorkerRoleFlag = "db-scylladb-cutover-worker-role"
)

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
