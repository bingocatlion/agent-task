// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

const (
	cutoverFixtureAPIRole            = "fixture_scylla_cutover_api"
	cutoverFixtureWorkerRole         = "fixture_scylla_cutover_worker"
	cutoverFixtureDecisionRole       = "fixture_scylla_cutover_decision"
	scyllaCutoverAuthorityFixtureEnv = scyllaMigrationFixturePrefix + "CUTOVER_AUTHORITY"
)

func TestMySQLScyllaCutoverCommandScope(t *testing.T) {
	const api = "fixture_cutover_api"
	const worker = "fixture_cutover_worker"
	for _, cmd := range []struct {
		name, action string
		options      []string
		wantError    string
	}{
		{"plan", migrationScyllaCutoverPlan, nil, ""},
		{"ordinary startup", "", nil, "flags require a migration-scylladb action"},
		{"other migration", migrationScyllaPlanAction, nil, "cannot be used"},
		{"project override", migrationScyllaCutoverPlan, []string{"-db-project=other"}, "-db-project cannot be used"},
		{"extra positional argument", migrationScyllaCutoverPlan, []string{"unexpected"}, "does not accept positional arguments"},
	} {
		t.Run(cmd.name, func(t *testing.T) {
			fs := flag.NewFlagSet(cmd.name, flag.ContinueOnError)
			fs.String("db-project", "", "")
			settings := registerMySQLScyllaMigrationFlags(fs)
			args := append([]string{"-" + scyllaCutoverAPIRoleFlag + "=" + api, "-" + scyllaCutoverWorkerRoleFlag + "=" + worker}, cmd.options...)
			if err := fs.Parse(args); err != nil {
				t.Fatal(err)
			}
			err := validateMySQLScyllaCommandFlags(fs, cmd.action)
			if cmd.wantError == "" {
				if err != nil || settings.cutoverAPI != api || settings.cutoverWorker != worker {
					t.Fatalf("valid plan flags were not accepted: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), cmd.wantError) {
				t.Fatalf("unsafe plan flags were accepted: %v", err)
			}
		})
	}
	var output bytes.Buffer
	if err := writeMySQLScyllaCutoverPlan(t.Context(), "mysql", api, worker, &output); err == nil || output.Len() != 0 {
		t.Fatal("wrong database driver returned a plan")
	}
	if err := writeMySQLScyllaCutoverPlan(t.Context(), "scylladb", api, api, &output); err == nil || output.Len() != 0 {
		t.Fatal("shared API and Worker role returned a plan")
	}
}

func testScyllaCutoverPlanFixture(t *testing.T, digest, previousWorkerRole string, workload *scylladb.MySQLScyllaRecommissionWorkload,
	invoke func(authorization, apiRole, workerRole string) ([]byte, error),
) []byte {
	t.Helper()
	if body, err := invoke(strings.Repeat("0", 64), cutoverFixtureAPIRole, cutoverFixtureWorkerRole); err == nil || len(body) != 0 {
		t.Fatal("cutover planning accepted a different v28 authorization digest")
	}
	if body, err := invoke(digest, cutoverFixtureAPIRole, previousWorkerRole); err == nil || len(body) != 0 {
		t.Fatal("cutover planning accepted the previous Worker role")
	}
	body, err := invoke(digest, cutoverFixtureAPIRole, cutoverFixtureWorkerRole)
	var plan scylladb.MySQLScyllaCutoverPlan
	if err != nil || json.Unmarshal(body, &plan) != nil || plan.Kind != "scylladb-mysql-cutover-plan" || plan.Version != 1 ||
		plan.VerifiedDecisionSHA256 != digest || plan.APIRole != cutoverFixtureAPIRole || plan.WorkerRole != cutoverFixtureWorkerRole ||
		plan.WorkloadRunID != workload.RunID || plan.WorkloadFingerprint != workload.Fingerprint || len(plan.NativeSnapshotSHA256) != 64 ||
		plan.CutoverRelease.Version != 29 || plan.CutoverRelease.Filename != "029_execution_mysql_runtime_cutover.cql" ||
		len(plan.CutoverRelease.SHA256) != 64 ||
		plan.APIGrants.SelectKeyspace != plan.Keyspace || plan.WorkerGrants.SelectKeyspace != plan.Keyspace ||
		len(plan.APIGrants.ModifyTables) != 41 || len(plan.WorkerGrants.ModifyTables) != 18 ||
		plan.RuntimeWriterAuthorized || len(plan.Tables) != 52 {
		t.Fatalf("invalid read-only ordinary runtime cutover plan: %v", err)
	}
	if replay, err := invoke(digest, cutoverFixtureAPIRole, cutoverFixtureWorkerRole); err != nil || !bytes.Equal(body, replay) {
		t.Fatalf("cutover plan replay changed for unchanged evidence: %v", err)
	}
	t.Log("RECOMMISSION_CUTOVER_PLAN verified a read-only plan, stable replay, live Worker refusal and exact authorization")
	return body
}

func (f mysqlScyllaHandoffFixture) testScyllaCutoverAuthorityFixture(t *testing.T, candidate reverseCandidateFixture,
	auditorRole, auditorPassword, decisionPassword, authorization string, workload scylladb.MySQLScyllaRecommissionWorkload,
	plan []byte, control func(string),
) []byte {
	t.Helper()
	if len(plan) == 0 || !strings.HasPrefix(f.candidate.Administrator.Keyspace, "mantis_test_") {
		t.Fatal("runtime cutover fixture requires the verified offline plan and a disposable keyspace")
	}
	planSHA := scyllaReverseReceiptDigest(plan)
	invoke := func(action, verifiedPlan, installed, decisionRole string) ([]byte, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
		defer cancel()
		args := []string{"-db-driver=scylladb", "-db-action=" + action, "-" + scyllaCutoverAPIRoleFlag + "=" + cutoverFixtureAPIRole,
			"-" + scyllaCutoverWorkerRoleFlag + "=" + cutoverFixtureWorkerRole, "-" + scyllaCutoverPlanFlag + "=" + verifiedPlan}
		if action != migrationScyllaCutoverCatalog {
			args = append(args, "-"+scyllaCutoverInstalledFlag+"="+installed, "-"+scyllaCutoverDecisionRoleFlag+"="+decisionRole)
		}
		cmd := exec.CommandContext(ctx, f.cli.binary, args...)
		cmd.Dir = f.cli.workdir
		for _, setting := range f.environment(f.cli.source) {
			name, _, _ := strings.Cut(setting, "=")
			switch name {
			case executionScyllaEnv + "HOSTS", executionScyllaEnv + "PORT", executionScyllaEnv + "DATACENTER",
				executionScyllaEnv + "KEYSPACE", executionScyllaEnv + "TLS_SERVER_NAME", executionScyllaEnv + "CA_FILE",
				scyllaMigrationSourceEnv, scyllaOfflineEnv + "ADMIN_USERNAME", scyllaOfflineEnv + "STAGE_USERNAME", scyllaOfflineEnv + "VERIFY_USERNAME":
				cmd.Env = append(cmd.Env, setting)
			case scyllaOfflineEnv + "ADMIN_PASSWORD":
				if action == migrationScyllaCutoverCatalog {
					cmd.Env = append(cmd.Env, setting)
				}
			}
		}
		cmd.Env = append(cmd.Env, scyllaRecommissionWorkerEnv+"AUTHORIZATION_SHA256="+authorization,
			scyllaRecommissionWorkerEnv+"AUDITOR_USERNAME="+auditorRole,
			scyllaReturnAuditorPasswordEnv+"="+auditorPassword, reverseMySQLReaderEnv+"="+candidate.readerDSN,
			scyllaRecommissionWorkerEnv+"WORKLOAD_RUN_ID="+workload.RunID,
			scyllaRecommissionWorkerEnv+"WORKLOAD_FINGERPRINT="+workload.Fingerprint)
		if action == migrationScyllaCutoverAuthorize {
			cmd.Env = append(cmd.Env, scyllaCutoverDecisionPasswordEnv+"="+decisionPassword)
		}
		var log bytes.Buffer
		cmd.Stderr = &log
		out, err := cmd.Output()
		redact := reverseHandoffFixtureRedactor(append(append([]string{}, f.cli.secrets...), auditorPassword, decisionPassword, candidate.readerDSN))
		if err != nil {
			return out, fmt.Errorf("%w: %s", err, redact.Replace(log.String()))
		}
		if log.Len() != 0 || redact.Replace(string(out)) != string(out) {
			t.Fatal("cutover fixture emitted diagnostics or leaked a credential")
		}
		return out, nil
	}
	reject := func(action, verifiedPlan, installed, decisionRole, expected string) {
		t.Helper()
		if raw, err := invoke(action, verifiedPlan, installed, decisionRole); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), expected) {
			t.Fatalf("%s did not reject %q without producing a receipt: %v", action, expected, err)
		}
	}
	control("cutover-catalog")
	reject(migrationScyllaCutoverCatalog, strings.Repeat("0", 64), "", "", "plan differs from the independently verified SHA-256")
	installed, err := invoke(migrationScyllaCutoverCatalog, planSHA, "", "")
	var catalog scylladb.MySQLScyllaCutoverInstallReceipt
	if err != nil || json.Unmarshal(installed, &catalog) != nil || catalog.Kind != "scylladb-mysql-cutover-catalog" ||
		catalog.Release.Version != 29 || catalog.JournalID == (gocql.UUID{}) || catalog.VerifiedPlanSHA256 != planSHA || catalog.RuntimeWriterAuthorized {
		t.Fatalf("v29 catalog did not install its exact authorized plan and journal: %v", err)
	}
	if again, err := invoke(migrationScyllaCutoverCatalog, planSHA, "", ""); err != nil || !bytes.Equal(again, installed) {
		t.Fatalf("v29 catalog replay changed the exact installation receipt: %v", err)
	}
	control("cutover-authorize")
	installedSHA := scyllaReverseReceiptDigest(installed)
	reject(migrationScyllaCutoverAuthorize, planSHA, strings.Repeat("0", 64), cutoverFixtureDecisionRole, "installation differs from the independently verified SHA-256")
	func() {
		candidate.exec(t, "SET PERSIST_ONLY super_read_only = OFF")
		defer candidate.exec(t, "SET PERSIST_ONLY super_read_only = ON")
		reject(migrationScyllaCutoverAuthorize, planSHA, installedSHA, cutoverFixtureDecisionRole, "candidate fence")
	}()
	func() {
		mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST_ONLY super_read_only = OFF")
		defer mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST_ONLY super_read_only = ON")
		reject(migrationScyllaCutoverAuthorize, planSHA, installedSHA, cutoverFixtureDecisionRole, "persisted MySQL super_read_only")
	}()
	terminal, err := invoke(migrationScyllaCutoverAuthorize, planSHA, installedSHA, cutoverFixtureDecisionRole)
	var decision scylladb.MySQLScyllaCutoverDecision
	if err != nil || json.Unmarshal(terminal, &decision) != nil || decision.Kind != "scylladb-mysql-runtime-cutover-authorized" ||
		decision.VerifiedInstallSHA256 != installedSHA || decision.Installed != catalog || !decision.RuntimeWriterAuthorized ||
		decision.DecisionRole != cutoverFixtureDecisionRole {
		t.Fatalf("v29 did not commit the exact ordinary runtime authority: %v", err)
	}
	if again, err := invoke(migrationScyllaCutoverAuthorize, planSHA, installedSHA, cutoverFixtureDecisionRole); err != nil || !bytes.Equal(again, terminal) {
		t.Fatalf("v29 terminal authorization replay changed: %v", err)
	}
	control("cutover-verify")
	if readback, err := invoke(migrationScyllaCutoverVerify, planSHA, installedSHA, cutoverFixtureDecisionRole); err != nil || !bytes.Equal(readback, terminal) {
		t.Fatalf("retiring the decision writer changed the independently verified v29 terminal receipt: %v", err)
	}
	t.Log("RECOMMISSION_CUTOVER_AUTHORITY verified v29 installation, both MySQL fences and independent terminal replay")
	return terminal
}
