// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/scyllaworker"
)

const scyllaRecommissionWorkerEnv = executionScyllaEnv + "RECOMMISSION_WORKER_"

func scyllaRecommissionWorkerConfigured() bool {
	return os.Getenv(scyllaRecommissionWorkerEnv+"AUTHORIZATION_SHA256") != "" ||
		os.Getenv(scyllaRecommissionWorkerEnv+"AUDITOR_USERNAME") != "" ||
		os.Getenv(scyllaRecommissionWorkerEnv+"WORKLOAD_RUN_ID") != "" ||
		os.Getenv(scyllaRecommissionWorkerEnv+"WORKLOAD_FINGERPRINT") != "" ||
		os.Getenv(scyllaRecommissionWorkerPasswordEnv) != ""
}

func scyllaRecommissionWorkerWorkload() (*scylladb.MySQLScyllaRecommissionWorkload, error) {
	id, fingerprint := os.Getenv(scyllaRecommissionWorkerEnv+"WORKLOAD_RUN_ID"), os.Getenv(scyllaRecommissionWorkerEnv+"WORKLOAD_FINGERPRINT")
	if id == "" && fingerprint == "" {
		return nil, nil
	}
	workload := &scylladb.MySQLScyllaRecommissionWorkload{RunID: id, Fingerprint: fingerprint}
	if err := workload.Validate(); err != nil {
		return nil, err
	}
	return workload, nil
}

func validateScyllaRecommissionWorker(cfg scylladb.ConnectionConfig) error {
	if cfg.Username != "" || cfg.Password != "" {
		return errors.New("recommissioned ScyllaDB Worker requires its dedicated credentials")
	}
	if dsn := flag.Lookup("mysql-dsn"); dsn != nil && dsn.Value.String() != "" {
		return errors.New("recommissioned ScyllaDB Worker cannot use -mysql-dsn")
	}
	for _, name := range []string{
		scyllaHandoffWorkerEnv + "USERNAME", scyllaHandoffWorkerEnv + "PASSWORD",
		scyllaHandoffWorkerEnv + "CANDIDATE_SHA256", scyllaHandoffWorkerEnv + "AUTHORIZATION_SHA256",
		executionScyllaEnv + "MIGRATION_USERNAME", executionScyllaEnv + "MIGRATION_PASSWORD",
		scyllaOfflineEnv + "ADMIN_PASSWORD", scyllaOfflineStagePasswordEnv, scyllaOfflineVerifyPasswordEnv,
		scyllaRestorePasswordEnv, scyllaRecommissionDecisionPasswordEnv,
		scyllaReverseMySQLCandidateAdminEnv, reverseMySQLHandoffEnv, reverseMySQLWriterEnv, "AGENTFLOW_MYSQL_DSN",
	} {
		if os.Getenv(name) != "" {
			return fmt.Errorf("recommissioned ScyllaDB Worker cannot use %s", name)
		}
	}
	for _, name := range []string{scyllaRecommissionWorkerEnv + "AUDITOR_USERNAME", scyllaReturnAuditorPasswordEnv,
		scyllaRecommissionWorkerPasswordEnv, scyllaMigrationSourceEnv, reverseMySQLReaderEnv} {
		if os.Getenv(name) == "" {
			return fmt.Errorf("recommissioned ScyllaDB Worker requires %s", name)
		}
	}
	digest := os.Getenv(scyllaRecommissionWorkerEnv + "AUTHORIZATION_SHA256")
	if len(digest) != 64 || strings.Trim(digest, "0123456789abcdef") != "" {
		return fmt.Errorf("recommissioned ScyllaDB Worker requires the verified decision SHA-256 via %sAUTHORIZATION_SHA256", scyllaRecommissionWorkerEnv)
	}
	return nil
}

func startScyllaRecommissionWorker(ctx context.Context, cfg scylladb.ConnectionConfig, instance runstore.Instance) (scylladb.MySQLScyllaRecommissionWorkerStores, error) {
	var zero scylladb.MySQLScyllaRecommissionWorkerStores
	if err := validateScyllaRecommissionWorker(cfg); err != nil {
		return zero, err
	}
	workload, err := scyllaRecommissionWorkerWorkload()
	if err != nil {
		return zero, err
	}
	original, err := openMySQLScyllaSource(ctx)
	if err != nil {
		return zero, err
	}
	defer original.Close()
	const action = "ScyllaDB recommissioned Worker startup"
	returned, err := connectReverseMySQL(ctx, action, reverseMySQLReaderEnv, strings.TrimSpace(os.Getenv(reverseMySQLReaderEnv)))
	if err != nil {
		return zero, err
	}
	defer returned.Close()
	// The storage gate publishes the first heartbeat under both MySQL fences.
	stores, err := scylladb.StartMySQLScyllaRecommissionedWorker(ctx, mysqlScyllaCandidateWithoutPassword(cfg),
		os.Getenv(scyllaRecommissionWorkerEnv+"AUDITOR_USERNAME"), os.Getenv(scyllaReturnAuditorPasswordEnv),
		os.Getenv(scyllaRecommissionWorkerPasswordEnv), original, returned, os.Getenv(scyllaRecommissionWorkerEnv+"AUTHORIZATION_SHA256"),
		instance, scyllaworker.ServiceHeartbeatTTL, workload)
	if err != nil {
		return zero, sanitizeMySQLScyllaError(action, err)
	}
	return stores, nil
}

func scyllaRecommissionService(stores scylladb.MySQLScyllaRecommissionWorkerStores) scyllaworker.Service {
	return scyllaworker.Service{
		NativeScript: scyllaworker.NativeScript{Runs: stores.Runs, Tasks: stores.Tasks, Artifacts: stores.Artifacts},
		Admission:    stores.Admission, Claims: stores.Claims, Runners: stores.Runners, Instances: stores.Instances,
		FixedRunnerOnly: true, RequireHeartbeat: true, FirstHeartbeatAt: stores.FirstHeartbeatAt, PinnedRunID: stores.PinnedRunID,
	}
}
