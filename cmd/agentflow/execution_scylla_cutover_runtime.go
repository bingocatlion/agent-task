// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

const (
	scyllaCutoverRuntimeEnv     = executionScyllaEnv + "CUTOVER_RUNTIME_"
	scyllaCutoverBusinessDigest = scyllaCutoverRuntimeEnv + "BUSINESS_DOMAIN_CATALOG_SHA256"
)

func scyllaCutoverRuntimeConfigured() bool {
	for _, setting := range []string{"USERNAME", "PASSWORD", "AUDITOR_USERNAME", "AUTHORIZATION_SHA256", "BUSINESS_DOMAIN_CATALOG_SHA256"} {
		if os.Getenv(scyllaCutoverRuntimeEnv+setting) != "" {
			return true
		}
	}
	return false
}

func validateScyllaCutoverRuntime(cfg scylladb.ConnectionConfig) error {
	if cfg.Username != "" || cfg.Password != "" {
		return errors.New("ScyllaDB runtime cutover requires its dedicated credentials")
	}
	if dsn := flag.Lookup("mysql-dsn"); dsn != nil && dsn.Value.String() != "" {
		return errors.New("ScyllaDB runtime cutover cannot use -mysql-dsn")
	}
	if scyllaRecommissionWorkerConfigured() {
		return errors.New("ScyllaDB runtime cutover cannot use v28 Worker settings")
	}
	for _, name := range []string{
		scyllaHandoffWorkerEnv + "USERNAME", scyllaHandoffWorkerEnv + "PASSWORD",
		scyllaHandoffWorkerEnv + "CANDIDATE_SHA256", scyllaHandoffWorkerEnv + "AUTHORIZATION_SHA256",
		executionScyllaEnv + "MIGRATION_USERNAME", executionScyllaEnv + "MIGRATION_PASSWORD",
		scyllaOfflineEnv + "ADMIN_PASSWORD", scyllaOfflineStagePasswordEnv, scyllaOfflineVerifyPasswordEnv,
		scyllaRestorePasswordEnv, scyllaRecommissionDecisionPasswordEnv, scyllaCutoverDecisionPasswordEnv,
		scyllaReverseMySQLCandidateAdminEnv, reverseMySQLHandoffEnv, reverseMySQLWriterEnv, "AGENTFLOW_MYSQL_DSN",
	} {
		if os.Getenv(name) != "" {
			return fmt.Errorf("ScyllaDB runtime cutover cannot use %s", name)
		}
	}
	for _, name := range []string{
		scyllaCutoverRuntimeEnv + "USERNAME", scyllaCutoverRuntimeEnv + "PASSWORD",
		scyllaCutoverRuntimeEnv + "AUDITOR_USERNAME", scyllaReturnAuditorPasswordEnv,
		scyllaMigrationSourceEnv, reverseMySQLReaderEnv,
	} {
		if os.Getenv(name) == "" {
			return fmt.Errorf("ScyllaDB runtime cutover requires %s", name)
		}
	}
	const digestName = scyllaCutoverRuntimeEnv + "AUTHORIZATION_SHA256"
	digest := os.Getenv(digestName)
	if len(digest) != 64 || strings.Trim(digest, "0123456789abcdef") != "" {
		return fmt.Errorf("ScyllaDB runtime cutover requires the verified decision SHA-256 via %s", digestName)
	}
	if digest := os.Getenv(scyllaCutoverBusinessDigest); digest != "" && (len(digest) != 64 || strings.Trim(digest, "0123456789abcdef") != "") {
		return fmt.Errorf("ScyllaDB runtime report directory requires the verified receipt SHA-256 via %s", scyllaCutoverBusinessDigest)
	}
	return nil
}

func openScyllaCutoverRuntime(ctx context.Context, cfg scylladb.ConnectionConfig, service string,
	ready func(context.Context, *gocql.Session) (func(), error),
) (*gocql.Session, error) {
	if err := validateScyllaCutoverRuntime(cfg); err != nil {
		return nil, err
	}
	original, err := openMySQLScyllaSource(ctx)
	if err != nil {
		return nil, err
	}
	defer original.Close()
	const action = "ScyllaDB runtime cutover startup"
	returned, err := connectReverseMySQL(ctx, action, reverseMySQLReaderEnv, strings.TrimSpace(os.Getenv(reverseMySQLReaderEnv)))
	if err != nil {
		return nil, err
	}
	defer returned.Close()
	session, err := scylladb.OpenMySQLScyllaCutoverRuntime(ctx, mysqlScyllaCandidateWithoutPassword(cfg),
		os.Getenv(scyllaCutoverRuntimeEnv+"AUDITOR_USERNAME"), os.Getenv(scyllaReturnAuditorPasswordEnv),
		os.Getenv(scyllaCutoverRuntimeEnv+"USERNAME"), os.Getenv(scyllaCutoverRuntimeEnv+"PASSWORD"),
		original, returned, os.Getenv(scyllaCutoverRuntimeEnv+"AUTHORIZATION_SHA256"), os.Getenv(scyllaCutoverBusinessDigest), service, ready)
	return session, sanitizeMySQLScyllaError(action, err)
}
