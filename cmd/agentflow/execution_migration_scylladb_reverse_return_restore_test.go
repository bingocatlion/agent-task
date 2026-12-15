// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

// The loopback fixture controller owns the disposable Scylla host maintenance
// transitions. It provisions roles after the old 056 auditor-only state has
// been independently proved, with the external listener disabled during the
// local maintenance step. No production command launches this controller.
const scyllaProjectRestoreControlEnv = scyllaMigrationFixturePrefix + "RESTORE_CONTROL"

func (f mysqlScyllaHandoffFixture) testScyllaProjectRestore(t *testing.T, candidate reverseCandidateFixture, plan scylladb.ScyllaMySQLReversePlan,
	intent executionstorage.ScyllaMySQLReturnIntent, decision executionstorage.ScyllaMySQLReturnReceipt, terminal []byte,
	operatorDSN, auditorPassword string,
) {
	t.Helper()
	controlPath := os.Getenv(scyllaProjectRestoreControlEnv)
	if !filepath.IsAbs(controlPath) || !decision.RuntimeWriterAuthorized || os.Getenv(scyllaPostWriteAuditFixtureEnv) != "1" ||
		!strings.HasPrefix(candidate.binding.Database, "mantis_test_reverse_e2e_") ||
		!strings.HasPrefix(f.candidate.Administrator.Keyspace, "mantis_test_") {
		t.Fatal("project restore requires the disposable three-store authorize audit and an absolute fixture controller path")
	}
	ctx := t.Context()
	const restorer = "fixture_scylla_post_write_restorer"
	restorerPassword := rand.Text()
	t.Setenv(scyllaRestorePasswordEnv, restorerPassword)
	requireFrozenStores := func() {
		t.Helper()
		f.assertSourceFrozen(t)
		var frozen, persisted bool
		err := candidate.admin.QueryRowContext(ctx, `SELECT @@GLOBAL.super_read_only,
			EXISTS(SELECT 1 FROM performance_schema.persisted_variables WHERE LOWER(VARIABLE_NAME)='super_read_only' AND VARIABLE_VALUE='ON')`).
			Scan(&frozen, &persisted)
		if err != nil || !frozen || !persisted {
			t.Fatalf("ScyllaDB restore fixture requires the candidate writer durably frozen: %v", err)
		}
	}
	redact := reverseHandoffFixtureRedactor(append(append([]string{}, f.cli.secrets...), auditorPassword, restorerPassword))
	control := func(step string) {
		t.Helper()
		requireFrozenStores()
		bounded, stop := context.WithTimeout(ctx, 3*time.Minute)
		defer stop()
		cmd := exec.CommandContext(bounded, controlPath, step)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), scyllaRestorePasswordEnv + "=" + restorerPassword,
			"MANTIS_EXECUTION_TEST_RESTORE_SCYLLA_AUDITOR=" + intent.ScyllaAuditor,
			"MANTIS_EXECUTION_TEST_RESTORE_SCYLLA_RESTORER=" + restorer}
		for _, name := range []string{"KEYSPACE", "ADMIN_USERNAME", "ADMIN_PASSWORD"} {
			key := scyllaMigrationFixturePrefix + name
			cmd.Env = append(cmd.Env, key+"="+os.Getenv(key))
		}
		for _, setting := range os.Environ() {
			if strings.HasPrefix(setting, "MANTIS_EXECUTION_TEST_RESTORE_CONTROLLER_") {
				cmd.Env = append(cmd.Env, setting)
			}
		}
		cmd.Env = append(cmd.Env, "MANTIS_EXECUTION_TEST_RESTORE_CONTROLLER_AUDITOR_PASSWORD="+auditorPassword)
		output, err := cmd.CombinedOutput()
		if message := strings.TrimSpace(redact.Replace(string(output))); message != "" {
			t.Logf("disposable Scylla maintenance transition %s: %s", step, message)
		}
		if err != nil {
			t.Fatalf("disposable Scylla maintenance transition %s failed (%v)", step, err)
		}
		requireFrozenStores()
	}
	authorization := scyllaReverseReceiptDigest(terminal)
	args := []string{"-" + scyllaReturnVerifiedAuthorizationFlag + "=" + authorization}
	invoke := func(action string, args ...string) ([]byte, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		return f.scyllaReturnFixtureCommand(ctx, candidate, plan, intent, operatorDSN, auditorPassword, action, true, args...)
	}
	auditBody, err := invoke(migrationScyllaReturnPostWriteAudit, args...)
	var audit executionstorage.ScyllaMySQLPostWriteAudit
	if err != nil || json.Unmarshal(auditBody, &audit) != nil || audit.CandidateProjectName == nil || !audit.ProjectNameChanged {
		t.Fatalf("could not reproduce the legitimate post-write state before restore: %v", err)
	}
	args = append(args, "-"+scyllaRestoreAuditFlag+"="+audit.AuditSHA256, "-"+scyllaRestoreRoleFlag+"="+restorer)
	control("catalog")
	catalogBody, err := invoke(migrationScyllaRestoreCatalog, args...)
	var catalog scylladb.MySQLScyllaProjectRestoreCatalogReceipt
	if err != nil || json.Unmarshal(catalogBody, &catalog) != nil || catalog.Version != plan.CatalogVersion+1 ||
		catalog.AuditSHA256 != audit.AuditSHA256 {
		t.Fatalf("project restore catalog did not extend the exact sealed source catalog: %v", err)
	}
	if replay, err := invoke(migrationScyllaRestoreCatalog, args...); err != nil || !bytes.Equal(replay, catalogBody) {
		t.Fatalf("the same catalog action changed its bound receipt: %v", err)
	}
	control("apply")
	if raw, err := invoke(migrationScyllaRestoreApply, append(append([]string{}, args...),
		"-"+scyllaRestoreAuditFlag+"="+strings.Repeat("a", 64))...); err == nil || len(raw) != 0 {
		t.Fatal("a different audited candidate change restored the project")
	}
	cfg := f.candidate.Administrator
	cfg.Username, cfg.Password = restorer, restorerPassword
	restorerSession, err := scylladb.OpenConnection(ctx, cfg)
	if err != nil {
		t.Fatal("the exact restore fixture login could not authenticate")
	}
	// The nonexistent sentinel requires the same table-wide MODIFY grant.
	// The fixture never attempts to remove the genuine v25 fence.
	err = restorerSession.QueryWithContext(ctx, "DELETE FROM "+f.table("mysql_handoff")+" WHERE scope=?",
		"fixture-restore-forbidden-sentinel").Consistency(gocql.LocalQuorum).Exec()
	restorerSession.Close()
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "permission") {
		t.Fatal("the dedicated restore login did not prove its inability to change the immutable v25 fence")
	}
	out, err := invoke(migrationScyllaRestoreApply, args...)
	var applied scylladb.MySQLScyllaProjectRestoreReceipt
	if err != nil || json.Unmarshal(out, &applied) != nil || applied.AuditSHA256 != audit.AuditSHA256 ||
		applied.RestoreJournalID != catalog.RestoreJournalID || applied.RestoreReleaseSHA256 != catalog.ReleaseSHA256 ||
		applied.RestoredName != *audit.CandidateProjectName || applied.RestoredProjectVersion != applied.PreviousProjectVersion+1 {
		t.Fatalf("actual isolated Scylla restore did not bind the committed name and native authority: %v", err)
	}
	if replay, err := invoke(migrationScyllaRestoreApply, args...); err != nil || !bytes.Equal(replay, out) {
		t.Fatalf("the same project restore did not replay its exact record: %v", err)
	}

	control("verify")
	verified, err := invoke(migrationScyllaRestoreVerify, args...)
	if err != nil || !bytes.Equal(verified, out) {
		t.Fatalf("independent read-only verification did not reproduce the project restore: %v", err)
	}
	if plan.Version == executionstorage.ScyllaMySQLReverseNativeIssueFormat {
		t.Run("worker_recommission_plan", func(t *testing.T) {
			const nextRole = "fixture_scylla_recommission_worker"
			digest := scyllaReverseReceiptDigest(verified)
			propose := func(role, sha string) ([]byte, error) {
				t.Helper()
				flags := append(append([]string{}, args...), "-"+scyllaRecommissionRoleFlag+"="+role, "-"+scyllaVerifiedRestoreFlag+"="+sha)
				awaitReverseCandidateFixtureClients(t, candidate.admin)
				return f.scyllaReturnFixtureCommand(ctx, candidate, plan, intent, operatorDSN, auditorPassword, migrationScyllaRecommissionPlan, true, flags...)
			}
			body, err := propose(nextRole, digest)
			var proof scylladb.MySQLScyllaWorkerRecommissionPlan
			if err != nil || json.Unmarshal(body, &proof) != nil || proof.Kind != "scylladb-mysql-worker-recommission-plan" ||
				proof.Version != 1 || proof.RestoreCatalogVersion != 27 || proof.ForwardVerifiedStageSHA256 != f.intent.VerifiedStageSHA256 ||
				proof.RetiredWorkerRole != f.intent.RuntimeRole || proof.NextWorkerRole != nextRole ||
				proof.VerifiedRestoreSHA256 != digest || proof.Restore != applied || proof.RuntimeWriterAuthorized {
				t.Fatalf("read-only Worker plan did not bind the verified v27 restore and role transition: %v", err)
			}
			if replay, err := propose(nextRole, digest); err != nil || !bytes.Equal(replay, body) {
				t.Fatalf("the same Worker plan did not replay its exact receipt: %v", err)
			}
			wrongDigest := scyllaReverseReceiptDigest(bytes.TrimSuffix(verified, []byte("\n")))
			if raw, err := propose(nextRole, wrongDigest); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "differs from the verified restore") {
				t.Fatal("Worker planning accepted a restore digest missing the final newline or emitted a receipt")
			}
			if raw, err := propose(f.intent.RuntimeRole, digest); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "requires a fresh role") {
				t.Fatal("Worker planning accepted the retired role or emitted a receipt")
			}
		})
	}
	if retired, err := scylladb.OpenConnection(ctx, cfg); err == nil {
		retired.Close()
		t.Fatal("the restore login still connects after the isolated fixture retires it")
	}
	if retired, err := scylladb.OpenConnection(ctx, f.candidate.Administrator); err == nil {
		retired.Close()
		t.Fatal("the original administrator still connects after the restore controller retires it")
	}
	cfg.Username, cfg.Password = intent.ScyllaAuditor, auditorPassword
	auditor, err := scylladb.OpenConnection(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer auditor.Close()
	if err := scylladb.RequireMySQLScyllaRuntimeAllowed(ctx, auditor, cfg.Keyspace); err == nil {
		t.Fatal("the previous ordinary Scylla Worker path reopened after restoring the project")
	}
	requireFrozenStores()
}
