// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"strings"
	"testing"

	"agentflow/internal/runstore/scylladb"
)

func TestScyllaRecommissionWorkerOptIn(t *testing.T) {
	dedicated := []string{scyllaRecommissionWorkerEnv + "AUTHORIZATION_SHA256",
		scyllaRecommissionWorkerEnv + "AUDITOR_USERNAME", scyllaRecommissionWorkerPasswordEnv}
	for _, name := range dedicated {
		t.Setenv(name, "")
	}
	t.Setenv(scyllaReturnAuditorPasswordEnv, "shared-auditor")
	t.Setenv(scyllaHandoffWorkerEnv+"USERNAME", "legacy")
	if scyllaRecommissionWorkerConfigured() {
		t.Fatal("legacy handoff or shared auditor selected the recommission path")
	}
	for _, name := range dedicated {
		t.Setenv(name, "partial")
		if !scyllaRecommissionWorkerConfigured() {
			t.Fatalf("partial %s could fall back to an ordinary Worker", name)
		}
		t.Setenv(name, "")
	}
}

func TestScyllaRecommissionWorkerCredentials(t *testing.T) {
	mixed := []string{
		scyllaHandoffWorkerEnv + "USERNAME", scyllaHandoffWorkerEnv + "PASSWORD",
		scyllaHandoffWorkerEnv + "CANDIDATE_SHA256", scyllaHandoffWorkerEnv + "AUTHORIZATION_SHA256",
		executionScyllaEnv + "MIGRATION_USERNAME", executionScyllaEnv + "MIGRATION_PASSWORD",
		scyllaOfflineEnv + "ADMIN_PASSWORD", scyllaOfflineStagePasswordEnv, scyllaOfflineVerifyPasswordEnv,
		scyllaRestorePasswordEnv, scyllaRecommissionDecisionPasswordEnv,
		scyllaReverseMySQLCandidateAdminEnv, reverseMySQLHandoffEnv, reverseMySQLWriterEnv, "AGENTFLOW_MYSQL_DSN",
	}
	for _, name := range mixed {
		t.Setenv(name, "")
	}
	const authorization = scyllaRecommissionWorkerEnv + "AUTHORIZATION_SHA256"
	required := map[string]string{
		authorization: strings.Repeat("a", 64), scyllaRecommissionWorkerEnv + "AUDITOR_USERNAME": "auditor",
		scyllaReturnAuditorPasswordEnv: "private-auditor", scyllaRecommissionWorkerPasswordEnv: "private-worker",
		scyllaMigrationSourceEnv: "private-original", reverseMySQLReaderEnv: "private-returned",
	}
	for name, value := range required {
		t.Setenv(name, value)
	}
	cfg := scylladb.ConnectionConfig{}
	if err := validateScyllaRecommissionWorker(cfg); err != nil {
		t.Fatal(err)
	}
	reject := func(cfg scylladb.ConnectionConfig, reason string) {
		t.Helper()
		err := validateScyllaRecommissionWorker(cfg)
		if err == nil || !strings.Contains(err.Error(), reason) || strings.Contains(err.Error(), "private-") {
			t.Fatalf("invalid Worker inputs did not fail safely for %s", reason)
		}
	}
	for name, value := range required {
		t.Setenv(name, "")
		reject(cfg, name)
		t.Setenv(name, value)
	}
	for _, name := range mixed {
		t.Setenv(name, "private-conflict")
		reject(cfg, name)
		t.Setenv(name, "")
	}
	reject(scylladb.ConnectionConfig{Username: "private-role"}, "dedicated credentials")
	reject(scylladb.ConnectionConfig{Password: "private-password"}, "dedicated credentials")
	for _, digest := range []string{strings.Repeat("a", 63), strings.Repeat("A", 64), strings.Repeat("z", 64), required[authorization] + "\n"} {
		t.Setenv(authorization, digest)
		reject(cfg, authorization)
	}
}

func TestScyllaRecommissionWorkerServiceScope(t *testing.T) {
	pin, err := scylladb.RunIDForDispatch("fixture", "pinned-service")
	if err != nil {
		t.Fatal(err)
	}
	stores := scylladb.MySQLScyllaRecommissionWorkerStores{
		Runs: &scylladb.RunsRepo{}, Tasks: &scylladb.RunnerTasksRepo{}, Artifacts: &scylladb.ArtifactsRepo{},
		Admission: &scylladb.FixedAdmissionCoordinator{}, Claims: &scylladb.FixedWorkerClaims{},
		Runners: &scylladb.RunnersRepo{}, Instances: &scylladb.EngineInstancesRepo{},
		PinnedRunID: pin,
	}
	worker := scyllaRecommissionService(stores)
	if !worker.FixedRunnerOnly || !worker.RequireHeartbeat || worker.Issues != nil || worker.RunCalendar != nil ||
		worker.Runs != stores.Runs || worker.Tasks != stores.Tasks || worker.Artifacts != stores.Artifacts ||
		worker.Admission != stores.Admission || worker.Claims != stores.Claims || worker.Runners != stores.Runners ||
		worker.Instances != stores.Instances || worker.PinnedRunID != pin {
		t.Fatal("recommissioned Worker must use only the pinned fixed Runner stores and require heartbeat renewal")
	}
}

func TestScyllaRecommissionWorkerWorkloadRequiresBothPins(t *testing.T) {
	t.Setenv(scyllaRecommissionWorkerEnv+"WORKLOAD_RUN_ID", "")
	t.Setenv(scyllaRecommissionWorkerEnv+"WORKLOAD_FINGERPRINT", "")
	if workload, err := scyllaRecommissionWorkerWorkload(); workload != nil || err != nil {
		t.Fatal("the initial restored Worker unexpectedly requires a staged workload")
	}
	id, err := scylladb.RunIDForDispatch("fixture", "pinned-workload")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(scyllaRecommissionWorkerEnv+"WORKLOAD_RUN_ID", id)
	if workload, err := scyllaRecommissionWorkerWorkload(); workload != nil || err == nil {
		t.Fatal("an unpinned workload was accepted")
	}
	digest := strings.Repeat("a", 64)
	t.Setenv(scyllaRecommissionWorkerEnv+"WORKLOAD_FINGERPRINT", digest)
	if workload, err := scyllaRecommissionWorkerWorkload(); err != nil || workload == nil || workload.RunID != id || workload.Fingerprint != digest {
		t.Fatalf("exact workload scope was not parsed: %v", err)
	}
}
