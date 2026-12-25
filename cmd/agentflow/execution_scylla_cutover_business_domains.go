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
	installScyllaCutoverBusinessDomains = "install-scylladb-cutover-business-domains"
	verifyScyllaCutoverBusinessDomains  = "verify-scylladb-cutover-business-domains"
	installScyllaCutoverBusinessScope   = "install-scylladb-cutover-business-scope"
	verifyScyllaCutoverBusinessScope    = "verify-scylladb-cutover-business-scope"
)

func writeScyllaCutoverBusinessDomains(ctx context.Context, driver, action string, out io.Writer) error {
	if driver != "scylladb" {
		return fmt.Errorf("%s requires -db-driver scylladb", action)
	}
	cfg, err := executionScyllaConfig(false)
	if err != nil {
		return err
	}
	const adminEnv = scyllaOfflineEnv + "ADMIN_PASSWORD"
	adminPassword := os.Getenv(adminEnv)
	if (action == installScyllaCutoverBusinessDomains || action == installScyllaCutoverBusinessScope) != (adminPassword != "") {
		return fmt.Errorf("%s permits %s only for installation", action, adminEnv)
	}
	if cfg.Username != "" || cfg.Password != "" || os.Getenv(scyllaCutoverRuntimeEnv+"PASSWORD") != "" ||
		os.Getenv(executionScyllaEnv+"MIGRATION_PASSWORD") != "" || os.Getenv(scyllaCutoverDecisionPasswordEnv) != "" {
		return fmt.Errorf("%s requires a dedicated offline ScyllaDB configuration", action)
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
	candidate := mysqlScyllaCandidateWithoutPassword(cfg)
	candidate.Administrator.Password = adminPassword
	auditor, auditorPassword := os.Getenv(scyllaCutoverRuntimeEnv+"AUDITOR_USERNAME"), os.Getenv(scyllaReturnAuditorPasswordEnv)
	api, cutoverSHA256 := os.Getenv(scyllaCutoverRuntimeEnv+"USERNAME"), os.Getenv(scyllaCutoverRuntimeEnv+"AUTHORIZATION_SHA256")
	var receipt any
	if action == installScyllaCutoverBusinessScope || action == verifyScyllaCutoverBusinessScope {
		receipt, err = scylladb.MaintainMySQLScyllaCutoverBusinessScope(ctx, candidate, auditor, auditorPassword, api, cutoverSHA256,
			os.Getenv(scyllaCutoverBusinessDigest), original, returned)
	} else {
		receipt, err = scylladb.MaintainMySQLScyllaCutoverBusinessDomains(ctx, candidate, auditor, auditorPassword, api, cutoverSHA256, original, returned)
	}
	if err != nil {
		return sanitizeMySQLScyllaError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}
