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

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

// The loopback fixture controller owns the disposable Scylla host maintenance
// transitions. It provisions roles after the old 056 auditor-only state has
// been independently proved, with the external listener disabled during the
// local maintenance step. No production command launches this controller.
const scyllaProjectRestoreControlEnv = scyllaMigrationFixturePrefix + "RESTORE_CONTROL"
const scyllaWorkerRecommissionFixtureEnv = scyllaMigrationFixturePrefix + "RESTORE_RECOMMISSION"
const scyllaWorkerActivationFixtureEnv = scyllaMigrationFixturePrefix + "RESTORE_WORKER_ACTIVATION"

func (f mysqlScyllaHandoffFixture) testScyllaProjectRestore(t *testing.T, candidate reverseCandidateFixture, plan scylladb.ScyllaMySQLReversePlan,
	intent executionstorage.ScyllaMySQLReturnIntent, decision executionstorage.ScyllaMySQLReturnReceipt, terminal []byte,
	operatorDSN, auditorPassword string, archivedRuns ...domain.Run,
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
	decisionPassword := rand.Text()
	t.Setenv(scyllaRecommissionDecisionPasswordEnv, decisionPassword)
	workerPassword := rand.Text()
	t.Setenv(scyllaRecommissionWorkerPasswordEnv, workerPassword)
	cutoverPassword := rand.Text()
	cutoverAPI, cutoverWorker := rand.Text(), rand.Text()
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
	redact := reverseHandoffFixtureRedactor(append(append([]string{}, f.cli.secrets...), auditorPassword, restorerPassword, decisionPassword, workerPassword, cutoverPassword, cutoverAPI, cutoverWorker))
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
		if step == "recommission-authorize" || step == "recommission-verify" {
			cmd.Env = append(cmd.Env, scyllaRecommissionDecisionPasswordEnv+"="+decisionPassword)
		}
		if step == "recommission-worker-check" || step == "recommission-stage-work" || step == "recommission-seal-work" || strings.HasPrefix(step, "cutover-") {
			cmd.Env = append(cmd.Env, scyllaRecommissionWorkerPasswordEnv+"="+workerPassword)
		}
		runtimePhase := step == "cutover-overgrant" || step == "cutover-runtime" || strings.HasPrefix(step, "cutover-report-") ||
			strings.HasPrefix(step, "cutover-scope-") || strings.HasPrefix(step, "cutover-insight-") || strings.HasPrefix(step, "cutover-native-report-") ||
			step == "cutover-run-family-install" || step == "cutover-run-family-verify" || step == "cutover-run-family-reopen" || step == "cutover-run-family-freeze"
		if step == "cutover-authorize" || step == "cutover-verify" || runtimePhase {
			cmd.Env = append(cmd.Env, scyllaCutoverDecisionPasswordEnv+"="+cutoverPassword)
		}
		if runtimePhase {
			cmd.Env = append(cmd.Env, cutoverFixtureAPIPasswordEnv+"="+cutoverAPI, cutoverFixtureWorkerPasswordEnv+"="+cutoverWorker)
		}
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
	if plan.Version == executionstorage.ScyllaMySQLReverseInsightFormat {
		t.Log("SCYLLA_REPORT_RETURN_RESTORE verified the approved project change, immutable report history and independent replay")
	}
	if plan.Version == executionstorage.ScyllaMySQLReverseNativeIssueFormat || plan.Version == executionstorage.ScyllaMySQLReverseInsightFormat {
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
			if os.Getenv(scyllaWorkerRecommissionFixtureEnv) == "1" {
				t.Run("terminal_decision", func(t *testing.T) {
					decideArgs, receipt, decision := testScyllaWorkerRecommissionFixture(t, invoke, control, args, proof, scyllaReverseReceiptDigest(body))
					if os.Getenv(scyllaWorkerActivationFixtureEnv) == "1" {
						t.Run("worker_activation", func(t *testing.T) {
							cfg := f.candidate.Administrator
							cfg.Username, cfg.Password = nextRole, workerPassword
							before := testScyllaWorkerActivationFixture(t, invoke, control, decideArgs, receipt, decision, cfg, candidate)
							t.Run("worker_process", func(t *testing.T) {
								f.testScyllaRecommissionWorkerProcess(t, candidate, cfg, intent.ScyllaAuditor, auditorPassword, receipt)
								verifyArgs := append(append([]string{}, decideArgs...), "-"+scyllaVerifiedRecommissionDecisionFlag+"="+scyllaReverseReceiptDigest(receipt))
								if after, err := invoke(migrationScyllaRecommissionWorkerCheck, verifyArgs...); err != nil || !bytes.Equal(before, after) {
									t.Fatalf("clean Worker restart changed the verified activation evidence: %v", err)
								}
								if os.Getenv(scyllaRecommissionWorkloadFixtureBinaryEnv) != "" {
									t.Run("business_workload", func(t *testing.T) {
										workload := func() scylladb.MySQLScyllaRecommissionWorkload {
											control("recommission-stage-work")
											defer control("recommission-seal-work")
											return f.invokeScyllaRecommissionWorkload(t, "submit", cfg, auditorPassword, scyllaReverseReceiptDigest(receipt))
										}()
										cutover := f.testScyllaRecommissionWorkerRuntime(t, candidate, cfg, intent.ScyllaAuditor, auditorPassword, receipt, &workload)
										if plan.Version == executionstorage.ScyllaMySQLReverseInsightFormat && !t.Failed() {
											t.Log("SCYLLA_REPORT_RETURN_RECOMMISSION verified restored history, authorized Worker restart and real Runner settlement")
										}
										if os.Getenv(scyllaCutoverAuthorityFixtureEnv) == "1" {
											t.Run("cutover_authority", func(t *testing.T) {
												terminal := f.testScyllaCutoverAuthorityFixture(t, candidate, intent.ScyllaAuditor, auditorPassword, cutoverPassword,
													scyllaReverseReceiptDigest(receipt), workload, cutover, control)
												if !t.Run("overgrant_refusal", func(t *testing.T) {
													control("cutover-overgrant")
													f.testScyllaCutoverRuntimeFixture(t, candidate, intent.ScyllaAuditor, auditorPassword,
														cutoverAPI, cutoverWorker, terminal, workload.RunID, true, control)
												}) {
													return
												}
												t.Run("ordinary_runtime", func(t *testing.T) {
													control("cutover-runtime")
													f.testScyllaCutoverRuntimeFixture(t, candidate, intent.ScyllaAuditor, auditorPassword,
														cutoverAPI, cutoverWorker, terminal, workload.RunID, false, control, reportCutoverArchivedRuns(t, plan.Version, archivedRuns)...)
												})
											})
										}
									})
								}
							})
						})
					}
				})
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

func testScyllaWorkerRecommissionFixture(t *testing.T, invoke func(string, ...string) ([]byte, error), control func(string),
	restoreArgs []string, plan scylladb.MySQLScyllaWorkerRecommissionPlan, planSHA string,
) ([]string, []byte, scylladb.MySQLScyllaWorkerRecommissionDecision) {
	t.Helper()
	const decisionRole = "fixture_scylla_recommission_decision"
	base := func(nextRole, digest string) []string {
		return append(append([]string{}, restoreArgs...), "-"+scyllaRecommissionRoleFlag+"="+nextRole,
			"-"+scyllaVerifiedRestoreFlag+"="+plan.VerifiedRestoreSHA256, "-"+scyllaVerifiedRecommissionPlanFlag+"="+digest)
	}
	requireDenied := func(action, reason string, flags ...string) {
		t.Helper()
		if raw, err := invoke(action, flags...); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), reason) {
			t.Fatalf("%s did not reject %s without a receipt: %v", action, reason, err)
		}
	}
	catalogArgs := base(plan.NextWorkerRole, planSHA)
	control("recommission-catalog")
	requireDenied(migrationScyllaRecommissionCatalog, "plan differs", base(plan.NextWorkerRole, strings.Repeat("c", 64))...)
	installed, err := invoke(migrationScyllaRecommissionCatalog, catalogArgs...)
	var catalog scylladb.MySQLScyllaWorkerRecommissionCatalogReceipt
	if err != nil || json.Unmarshal(installed, &catalog) != nil || catalog.Version != 28 || catalog.PlanSHA256 != planSHA || catalog.JournalID == (gocql.UUID{}) {
		t.Fatalf("could not install the dedicated v28 authority catalog: %v", err)
	}
	if replay, err := invoke(migrationScyllaRecommissionCatalog, catalogArgs...); err != nil || !bytes.Equal(installed, replay) {
		t.Fatalf("v28 catalog replay changed its receipt: %v", err)
	}
	control("recommission-authorize")
	decisionFlag := "-" + scyllaRecommissionDecisionRoleFlag + "=" + decisionRole
	decisionArgs := append(append([]string{}, catalogArgs...), decisionFlag)
	requireDenied(migrationScyllaRecommissionVerify, "role inventory", decisionArgs...)
	body, err := invoke(migrationScyllaRecommissionAuthorize, decisionArgs...)
	var decision scylladb.MySQLScyllaWorkerRecommissionDecision
	if err != nil || json.Unmarshal(body, &decision) != nil || decision.Plan != plan || decision.Catalog != catalog ||
		decision.DecisionRole != decisionRole || !decision.RuntimeWriterAuthorized {
		t.Fatalf("could not commit the exact v28 decision: %v", err)
	}
	if replay, err := invoke(migrationScyllaRecommissionAuthorize, decisionArgs...); err != nil || !bytes.Equal(body, replay) {
		t.Fatalf("terminal decision did not replay byte for byte: %v", err)
	}
	conflicting := plan
	conflicting.NextWorkerRole = "fixture_scylla_conflicting_worker"
	conflictingJSON, err := json.Marshal(conflicting)
	if err != nil {
		t.Fatal(err)
	}
	conflictSHA := scyllaReverseReceiptDigest(append(conflictingJSON, '\n'))
	requireDenied(migrationScyllaRecommissionAuthorize, "exact immutable terminal decision", append(base(conflicting.NextWorkerRole, conflictSHA), decisionFlag)...)
	control("recommission-verify")
	verified, err := invoke(migrationScyllaRecommissionVerify, decisionArgs...)
	if err != nil || !bytes.Equal(body, verified) {
		t.Fatalf("read-only audit did not independently reproduce the v28 decision: %v", err)
	}
	return decisionArgs, verified, decision
}

func testScyllaWorkerActivationFixture(t *testing.T, invoke func(string, ...string) ([]byte, error), control func(string),
	decideArgs []string, decisionReceipt []byte, decision scylladb.MySQLScyllaWorkerRecommissionDecision,
	cfg scylladb.ConnectionConfig, candidate reverseCandidateFixture,
) []byte {
	t.Helper()
	check := func(digest string) ([]byte, error) {
		args := append(append([]string{}, decideArgs...), "-"+scyllaVerifiedRecommissionDecisionFlag+"="+digest)
		return invoke(migrationScyllaRecommissionWorkerCheck, args...)
	}
	digest := scyllaReverseReceiptDigest(decisionReceipt)
	if raw, err := check(digest); err == nil || len(raw) != 0 {
		t.Fatal("the activation check accepted the new role before it was provisioned")
	}
	control("recommission-worker-check")
	wrong := scyllaReverseReceiptDigest(bytes.TrimSuffix(decisionReceipt, []byte("\n")))
	if raw, err := check(wrong); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "decision differs from the independently verified SHA-256") {
		t.Fatalf("the activation check accepted a different decision digest or returned a receipt: %v", err)
	}
	func() {
		candidate.exec(t, "SET PERSIST_ONLY super_read_only = OFF")
		defer candidate.exec(t, "SET PERSIST_ONLY super_read_only = ON")
		if raw, err := check(digest); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "candidate fence") {
			t.Fatalf("the activation check accepted a lost durable candidate fence or returned a receipt: %v", err)
		}
	}()
	body, err := check(digest)
	var activation scylladb.MySQLScyllaWorkerActivationReceipt
	if err != nil || json.Unmarshal(body, &activation) != nil || activation.Decision != decision ||
		activation.VerifiedDecisionSHA256 != digest || !activation.WorkerLoginVerified {
		t.Fatalf("the fresh Worker login did not verify against the exact v28 decision: %v", err)
	}
	if replay, err := check(digest); err != nil || !bytes.Equal(body, replay) {
		t.Fatalf("the activation check did not replay its exact receipt: %v", err)
	}
	worker, err := scylladb.OpenConnection(t.Context(), cfg)
	if err != nil {
		t.Fatal("the verified Worker fixture login could not authenticate")
	}
	defer worker.Close()
	// A missing row exercises the same table permission without touching the
	// verified decision or mutating any resource if the fixture grants regress.
	query := "DELETE FROM " + cfg.Keyspace + ".mantis_execution_mysql_worker_recommission WHERE scope=?"
	err = worker.QueryWithContext(t.Context(), query, "fixture-worker-forbidden-sentinel").Exec()
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "permission") {
		t.Fatal("the Worker fixture login did not prove its inability to modify the v28 authority journal")
	}
	if err := scylladb.RequireMySQLScyllaRuntimeAllowed(t.Context(), worker, cfg.Keyspace); err == nil {
		t.Fatal("the ordinary runtime accepted the newly provisioned role on v28")
	}
	return body
}

func reportCutoverArchivedRuns(t *testing.T, format int, runs []domain.Run) []string {
	t.Helper()
	if format != executionstorage.ScyllaMySQLReverseInsightFormat {
		return nil
	}
	if len(runs) != 1 || runs[0].ID == "" {
		t.Fatal("report cutover requires the original sealed Runner settlement")
	}
	return []string{runs[0].ID}
}
