// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/runstore/scylladb"
)

func (f mysqlScyllaHandoffFixture) verifyScyllaMySQLRuntimeRestoreCommit(t *testing.T, candidate reverseCandidateFixture,
	invoke scyllaRuntimeRestoreFixtureCommand, planFile string, plan scylladb.MySQLScyllaRuntimeRestorePlan,
) {
	markSQL065FixturePhase(t, "historical-restore-apply")
	controlPath := os.Getenv(scyllaProjectRestoreControlEnv)
	if !filepath.IsAbs(controlPath) || !strings.HasPrefix(candidate.binding.Database, "mantis_test_reverse_e2e_") ||
		f.candidate.Administrator.Keyspace != "mantis_test_mysql_scylla_stage" || plan.Binding.Source.ProjectID != myScyllaFixtureProject {
		t.Fatal("SQL 065 historical lifecycle requires the exact disposable project and maintenance controller")
	}
	password := rand.Text()
	t.Setenv(runtimeRestorePasswordEnv, password)
	redact := reverseHandoffFixtureRedactor(append(append([]string{}, f.cli.secrets...), password, f.recoveryFixture.auditorPassword))
	checkFences := func() {
		t.Helper()
		f.assertSourceFrozen(t)
		var frozen, persisted bool
		err := candidate.admin.QueryRowContext(t.Context(), `SELECT @@GLOBAL.super_read_only,
			EXISTS(SELECT 1 FROM performance_schema.persisted_variables WHERE LOWER(VARIABLE_NAME)='super_read_only' AND VARIABLE_VALUE='ON')`).
			Scan(&frozen, &persisted)
		if err != nil || !frozen || !persisted {
			t.Fatalf("SQL 065 restore requires the disposable ordinary MySQL writer durably fenced: %v", err)
		}
	}
	control := func(step string) {
		t.Helper()
		checkFences()
		bounded, stop := context.WithTimeout(t.Context(), 3*time.Minute)
		defer stop()
		cmd := exec.CommandContext(bounded, controlPath, step)
		const prefix = "MANTIS_EXECUTION_TEST_RESTORE_CONTROLLER_"
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), runtimeRestorePasswordEnv + "=" + password,
			prefix + "AUDITOR_PASSWORD=" + f.recoveryFixture.auditorPassword, prefix + "HISTORICAL_PLAN_FILE=" + planFile}
		for _, key := range []string{prefix + "SCRATCH", prefix + "PORT", scyllaMigrationFixturePrefix + "KEYSPACE",
			scyllaMigrationFixturePrefix + "ADMIN_USERNAME", scyllaMigrationFixturePrefix + "ADMIN_PASSWORD"} {
			cmd.Env = append(cmd.Env, key+"="+os.Getenv(key))
		}
		output, err := cmd.CombinedOutput()
		if message := strings.TrimSpace(redact.Replace(string(output))); message != "" {
			t.Log(message)
		}
		if err != nil {
			t.Fatalf("SQL 065 isolated maintenance %s failed: %v", step, err)
		}
		checkFences()
	}
	deny := func(action, expected string, flags ...string) {
		t.Helper()
		if raw, err := invoke(action, planFile, plan.PlanSHA256, flags...); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), expected) {
			t.Fatalf("SQL 065 historical %s failed to deny the unverified operation: %v", action, err)
		}
	}
	const roleError = "all non-auditor logins disabled"
	deny(migrationRuntimeRestoreApply, "complete durable role closure")
	control("historical-apply")
	deny(migrationRuntimeRestoreVerify, roleError)
	applied, err := invoke(migrationRuntimeRestoreApply, planFile, plan.PlanSHA256)
	var application struct {
		Kind                    string `json:"kind"`
		PlanSHA256              string `json:"planSha256"`
		RuntimeWriterAuthorized bool   `json:"runtimeWriterAuthorized"`
	}
	if err != nil || json.Unmarshal(applied, &application) != nil || application.Kind != "scylladb-mysql-runtime-restore-applied" ||
		application.PlanSHA256 != plan.PlanSHA256 || application.RuntimeWriterAuthorized {
		t.Fatalf("SQL 065 did not apply the exact approved history on the isolated candidate: %v", err)
	}
	if replay, err := invoke(migrationRuntimeRestoreApply, planFile, plan.PlanSHA256); err != nil || !bytes.Equal(replay, applied) {
		t.Fatalf("SQL 065 historical apply changed on exact retry: %v", err)
	}
	t.Log("SQL065 applied and replayed the exact additive native ScyllaDB rows in the isolated project")
	markSQL065FixturePhase(t, "historical-restore-readback")
	control("historical-verify")
	verified, err := invoke(migrationRuntimeRestoreVerify, planFile, plan.PlanSHA256)
	var readback scylladb.MySQLScyllaRuntimeRestoreReadbackReceipt
	if err != nil || json.Unmarshal(verified, &readback) != nil || readback.Kind != "scylladb-mysql-runtime-restore-readback" ||
		readback.PlanSHA256 != plan.PlanSHA256 || readback.NativeBaselineSHA256 != plan.NativeBaselineSHA256 ||
		readback.NativeRowsSHA256 != plan.NativeRowsSHA256 || readback.ArchivedHistorySHA256 != plan.ArchivedHistorySHA256 ||
		!maps.Equal(readback.NativeRowCounts, plan.NativeRowCounts) || !maps.Equal(readback.ArchivedHistoryRows, plan.ArchivedHistoryRows) ||
		len(readback.PreparationSHA256) != 64 || readback.RuntimeWriterAuthorized {
		t.Fatalf("SQL 065 independent auditor did not read back the exact native union and history: %v", err)
	}
	if replay, err := invoke(migrationRuntimeRestoreVerify, planFile, plan.PlanSHA256); err != nil || !bytes.Equal(replay, verified) {
		t.Fatalf("SQL 065 independent historical readback changed on repeat: %v", err)
	}
	t.Log("SQL065 independently read back the preserved original rows and new dispatch, approval, Runner, artifact and checkpoint evidence")
	readbackFile := filepath.Join(t.TempDir(), "verified-restore-readback.json")
	if err := os.WriteFile(readbackFile, verified, 0o600); err != nil {
		t.Fatal(err)
	}
	readbackFlags := []string{"-" + runtimeRestoreReadbackFileFlag + "=" + readbackFile,
		"-" + runtimeRestoreVerifiedReadbackFlag + "=" + scyllaReverseReceiptDigest(verified)}
	deny(migrationRuntimePublicationVerify, "native readback is missing the approved historical publication", readbackFlags...)
	markSQL065FixturePhase(t, "historical-restore-publication")
	control("historical-publish")
	deny(migrationRuntimeRestorePublish, "requires the exact independently verified complete readback", readbackFlags[0],
		"-"+runtimeRestoreVerifiedReadbackFlag+"="+strings.Repeat("0", 64))
	published, err := invoke(migrationRuntimeRestorePublish, planFile, plan.PlanSHA256, readbackFlags...)
	var publication scylladb.MySQLScyllaRuntimeRestorePublication
	if err != nil || json.Unmarshal(published, &publication) != nil || publication.Kind != "sql065-restore-published" ||
		publication.PlanSHA256 != plan.PlanSHA256 || publication.ReadbackSHA256 != scyllaReverseReceiptDigest(verified) ||
		len(publication.Dispatches) != len(plan.Runs) || publication.RuntimeWriterAuthorized {
		t.Fatalf("SQL 065 did not publish the independently approved history: %v", err)
	}
	if replay, err := invoke(migrationRuntimeRestorePublish, planFile, plan.PlanSHA256, readbackFlags...); err != nil || !bytes.Equal(replay, published) {
		t.Fatalf("SQL 065 historical publication changed on replay: %v", err)
	}
	control("historical-seal")
	if replay, err := invoke(migrationRuntimePublicationVerify, planFile, plan.PlanSHA256, readbackFlags...); err != nil || !bytes.Equal(replay, published) {
		t.Fatalf("SQL 065 independent publication readback differed after closing the publisher login: %v", err)
	}
	checkFences()
	t.Log("SQL065 independently verified historical publication, original dispatch and artifact bytes with both runtime writers fenced")
}
