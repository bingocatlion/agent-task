// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/runstore/scylladb"
	"agentflow/migrations"

	"github.com/go-sql-driver/mysql"
)

const scyllaReturnFixtureModeEnv = scyllaMigrationFixturePrefix + "REVERSE_RETURN"

func (f mysqlScyllaHandoffFixture) testScyllaReverseReturn(t *testing.T, candidate reverseCandidateFixture,
	stage executionstorage.ScyllaMySQLReverseCandidateIntent, plan scylladb.ScyllaMySQLReversePlan, staged []byte,
	reader, mode string, runs ...domain.Run,
) {
	markSQL065FixturePhase(t, "recovery-candidate-preparation")
	if mode != "authorize" && mode != "abort" && mode != "recovery" {
		t.Fatal("requires a fresh disposable loopback three-store fixture and return mode authorize or abort")
	}
	ctx := t.Context()
	stageSHA := scyllaReverseReceiptDigest(staged)
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	history, err := f.scyllaReverseCandidateCommand(ctx, candidate, plan, migrationScyllaReconciliationVerify, true,
		scyllaReverseFixtureFormatArgs(plan, "-"+scyllaReconcileVerifiedCandidateFlag+"="+stageSHA)...)
	if err != nil {
		t.Fatal(err)
	}
	const operator = "'reverse_e2e_scylla_return'@'%'"
	const runtime = "'reverse_e2e_runtime'@'%'"
	const auditor = "fixture_scylla_return_auditor"
	operatorDSN := prepareScyllaMySQLReturnFixtureAccounts(t, candidate, operator, runtime)
	auditorPassword := rand.Text()
	intent := executionstorage.ScyllaMySQLReturnIntent{Stage: stage,
		VerifiedStageSHA256: stageSHA, VerifiedReconciliationSHA256: scyllaReverseReceiptDigest(history),
		OperatorAccount: "reverse_e2e_scylla_return@%", RuntimeAccount: "reverse_e2e_runtime@%", ScyllaAuditor: auditor}
	invoke := func(action string, sources bool, arg ...string) ([]byte, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		return f.scyllaReturnFixtureCommand(ctx, candidate, plan, intent, operatorDSN, auditorPassword, action, sources, arg...)
	}
	alterAccount := func(account, state string) {
		t.Helper()
		candidate.exec(t, "ALTER USER "+account+" ACCOUNT "+state)
	}
	if mode == "recovery" {
		f.testRecoveryCommands(t, candidate, reader, operator, runtime, auditor, auditorPassword, runs[0], invoke)
		return
	}
	alterAccount(reader, "LOCK")
	catalog, err := invoke(migrationScyllaReturnInit, false)
	var release struct {
		Kind          string `json:"kind"`
		Version       int    `json:"version"`
		ReleaseSHA256 string `json:"releaseSha256"`
	}
	if err != nil || json.Unmarshal(catalog, &release) != nil || release.Kind != "scylladb-mysql-return-catalog" || release.Version != 56 ||
		release.ReleaseSHA256 != scyllaReverseReceiptDigest([]byte(migrations.ExecutionMySQLScyllaReturnRelease)) {
		t.Fatalf("could not audit the real reverse return decision release: %v", err)
	}
	db := quoteReverseCandidateFixtureName(candidate.binding.Database)
	candidate.exec(t, "GRANT INSERT ON "+db+".execution_scylladb_reverse_handoff TO "+operator)
	grantScyllaReturnFixtureRuntime(t, candidate, runtime)
	alterAccount(reader, "UNLOCK")
	bound, err := invoke(migrationScyllaReturnBind, true)
	if err != nil {
		t.Fatal(err)
	}
	if replay, err := invoke(migrationScyllaReturnBind, true); err != nil || !bytes.Equal(replay, bound) {
		t.Fatalf("idempotent ScyllaDB source binding changed the independently proved destination: %v", err)
	}
	if _, raw, err := f.reverseRowsPlan(ctx, plan.AuthorizationSHA256, plan.FenceSHA256); err == nil || len(raw) != 0 ||
		!strings.Contains(err.Error(), "unexpected handoff scope") {
		t.Fatalf("an earlier ScyllaDB reverse operation accepted unbound return metadata: %v", err)
	}
	const wrongRuntime = "reverse_e2e_wrong_runtime@%"
	if raw, err := invoke(migrationScyllaReturnBind, true, "-"+scyllaReturnRuntimeFlag+"="+wrongRuntime); err == nil || len(raw) != 0 ||
		!strings.Contains(err.Error(), "already bound") {
		t.Fatalf("ScyllaDB source accepted a different authorization for the same sealed project: %v", err)
	}
	f.query(t, fmt.Sprintf("CREATE ROLE %q WITH LOGIN=true AND PASSWORD='%s'", auditor, auditorPassword))
	f.query(t, fmt.Sprintf("GRANT SELECT ON KEYSPACE %q TO %q", f.candidate.Administrator.Keyspace, auditor))
	f.query(t, fmt.Sprintf("GRANT DESCRIBE ON ALL ROLES TO %q", auditor))
	for _, table := range []string{"config", "clients", "batchlog", "paxos"} {
		f.query(t, fmt.Sprintf("GRANT SELECT ON system.%s TO %q", table, auditor))
	}
	f.query(t, fmt.Sprintf("ALTER ROLE %q WITH LOGIN=false", f.candidate.Reader))

	alterAccount(reader, "LOCK")
	alterAccount(operator, "UNLOCK")
	action := migrationScyllaReturnAuthorize
	if mode == "abort" {
		action = migrationScyllaReturnAbort
	}
	if raw, err := invoke(action, true); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "all non-auditor logins disabled") {
		t.Fatalf("return accepted an enabled ScyllaDB DBA login: %v", err)
	}
	f.query(t, fmt.Sprintf("ALTER ROLE %q WITH LOGIN=false", f.candidate.Administrator.Username))
	// An existing authenticated superuser connection can still write even
	// after LOGIN=false. This real connection must block the decision.
	if raw, err := invoke(action, true); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "including the DBA, to drain") {
		t.Fatalf("return accepted an undrained ScyllaDB DBA connection: %v", err)
	}
	f.admin.Close()
	f.awaitScyllaReturnAuditorOnly(t, auditor, auditorPassword)

	awaitReverseCandidateFixtureClients(t, candidate.admin)
	connection := openReverseCandidateFixture(t, operatorDSN)
	sourceCheckUsed := false
	_, err = executionstorage.DecideScyllaMySQLReturn(ctx, connection, intent, mode == "authorize",
		func(ctx context.Context, consume func(executionstorage.ScyllaMySQLReverseCandidateInput, string, func(context.Context) error) error) error {
			return scylladb.WithMySQLScyllaReturnSource(ctx, f.candidate, auditorPassword, f.sourceReader, f.intent, intent,
				func(input executionstorage.ScyllaMySQLReverseCandidateInput, binding string, recheck func(context.Context) error) error {
					return consume(input, binding, func(ctx context.Context) error {
						if _, err := f.sourceAdmin.ExecContext(ctx, "SET PERSIST_ONLY super_read_only=OFF"); err != nil {
							return err
						}
						sourceCheckUsed = true
						return recheck(ctx)
					})
				})
		})
	connection.Close()
	if sourceCheckUsed {
		mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST_ONLY super_read_only=ON")
	}
	if !sourceCheckUsed || err == nil || !strings.Contains(err.Error(), "persisted MySQL super_read_only") {
		t.Fatalf("return did not refuse the real loss of the original durable MySQL fence before commit: %v", err)
	}
	var count int
	if err := candidate.admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM execution_scylladb_reverse_handoff").Scan(&count); err != nil || count != 0 {
		t.Fatalf("lost original source fence left a terminal decision: %d %v", count, err)
	}
	terminal, err := invoke(action, true)
	if err != nil {
		t.Fatal(err)
	}
	var decision executionstorage.ScyllaMySQLReturnReceipt
	if err := json.Unmarshal(terminal, &decision); err != nil || decision.Binding != intent.Binding() ||
		decision.SourceBindingSHA256 != scyllaReverseReceiptDigest(bound) || decision.NativeSnapshotSHA256 != plan.NativeSnapshotSHA256 ||
		decision.ReleaseSHA256 != release.ReleaseSHA256 || decision.RuntimeWriterAuthorized != (mode == "authorize") {
		t.Fatalf("return did not commit the exact closed-source terminal decision: %+v %v", decision, err)
	}
	if replay, err := invoke(action, false); err != nil || !bytes.Equal(replay, terminal) {
		t.Fatalf("return replay needed source access or changed its immutable decision: %v", err)
	}
	opposite := migrationScyllaReturnAbort
	if mode == "abort" {
		opposite = migrationScyllaReturnAuthorize
	}
	if raw, err := invoke(opposite, false); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "different immutable handoff decision") {
		t.Fatalf("return accepted conflicting terminal authorization: %v", err)
	}
	alterAccount(operator, "LOCK")
	alterAccount(reader, "UNLOCK")
	if verified, err := invoke(migrationScyllaReturnVerify, false); err != nil || !bytes.Equal(verified, terminal) {
		t.Fatalf("independent read-only verifier did not preserve the immutable decision: %v", err)
	}
	alterAccount(reader, "LOCK")
	alterAccount(runtime, "UNLOCK")
	t.Run("mysql_return_worker_process", func(t *testing.T) {
		f.testScyllaReturnWorkerProcess(t, candidate, decision, terminal)
	})
	t.Run("mysql_return_repository", func(t *testing.T) {
		f.testScyllaReturnFixtureRuntime(t, candidate, decision, terminal, runs...)
	})
	if (os.Getenv(scyllaPostWriteAuditFixtureEnv) == "1" || plan.Version == executionstorage.ScyllaMySQLReverseInsightFormat) &&
		(plan.Version != executionstorage.ScyllaMySQLReverseNativeIssueFormat || decision.RuntimeWriterAuthorized) {
		t.Run("mysql_return_post_write_audit", func(t *testing.T) {
			f.testScyllaMySQLPostWriteAudit(t, candidate, decision, terminal, reader, runtime,
				func(action string, sources bool, flags ...string) ([]byte, error) {
					awaitReverseCandidateFixtureClients(t, candidate.admin)
					return f.scyllaReturnFixtureCommand(t.Context(), candidate, plan, intent, operatorDSN, auditorPassword, action, sources, flags...)
				})
		})
	}
	if os.Getenv(scyllaProjectRestoreControlEnv) != "" && decision.RuntimeWriterAuthorized {
		t.Run("mysql_return_restore_project", func(t *testing.T) {
			f.testScyllaProjectRestore(t, candidate, plan, intent, decision, terminal, operatorDSN, auditorPassword, runs...)
		})
	}
	f.assertSourceFrozen(t)
}

func (f mysqlScyllaHandoffFixture) awaitScyllaReturnAuditorOnly(t *testing.T, auditor, password string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := f.candidate.Administrator
	cfg.Username, cfg.Password = auditor, password
	session, err := scylladb.OpenConnection(ctx, cfg)
	if err != nil {
		t.Fatal("could not connect as the fixture return auditor")
	}
	defer session.Close()
	waitScyllaReverseRows(t, ctx, "all non-auditor ScyllaDB connections to drain", func() bool {
		rows := session.QueryWithContext(ctx, "SELECT username FROM system.clients").Iter()
		var user string
		clear := true
		for rows.Scan(&user) {
			clear = clear && user == auditor
		}
		if err := rows.Close(); err != nil {
			t.Fatal("could not read the fixture auditor's connection inventory")
		}
		return clear
	})
}

func prepareScyllaMySQLReturnFixtureAccounts(t *testing.T, candidate reverseCandidateFixture, operator, runtime string) string {
	t.Helper()
	cfg, err := mysql.ParseDSN(candidate.runtimeDSN)
	if err != nil {
		t.Fatal("invalid isolated candidate runtime DSN")
	}
	cfg.User, cfg.Passwd = "reverse_e2e_scylla_return", rand.Text()
	candidate.exec(t, "CREATE USER "+operator+" IDENTIFIED BY '"+cfg.Passwd+"' ACCOUNT LOCK")
	database := quoteReverseCandidateFixtureName(candidate.binding.Database)
	candidate.exec(t, "GRANT SELECT ON "+database+".* TO "+operator)
	for _, account := range []string{operator, runtime} {
		candidate.exec(t, "GRANT SHOW DATABASES ON *.* TO "+account)
		candidate.exec(t, "GRANT SELECT ON performance_schema.threads TO "+account)
		candidate.exec(t, "GRANT SELECT ON performance_schema.replication_connection_configuration TO "+account)
		candidate.exec(t, "GRANT SELECT (User, Host, account_locked, Super_priv, Create_user_priv, Grant_priv) ON mysql.user TO "+account)
	}
	return cfg.FormatDSN()
}

func grantScyllaReturnFixtureRuntime(t *testing.T, candidate reverseCandidateFixture, runtime string) {
	t.Helper()
	ctx := t.Context()
	rows, err := candidate.admin.QueryContext(ctx, "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() ORDER BY TABLE_NAME")
	if err != nil {
		t.Fatal("could not read isolated runtime tables")
	}
	var tables []string
	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		tables = append(tables, table)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		t.Fatal(err)
	}
	rows.Close()
	db := quoteReverseCandidateFixtureName(candidate.binding.Database)
	for _, table := range tables {
		if table != scyllaReverseFixtureArchive {
			candidate.exec(t, "GRANT SELECT ON "+db+"."+quoteReverseCandidateFixtureName(table)+" TO "+runtime)
		}
	}
	candidate.exec(t, "GRANT INSERT, UPDATE, DELETE ON "+db+".engine_instances TO "+runtime)
	candidate.exec(t, "GRANT UPDATE (name) ON "+db+".projects TO "+runtime)
}

func (f mysqlScyllaHandoffFixture) testScyllaReturnFixtureRuntime(t *testing.T, candidate reverseCandidateFixture,
	decision executionstorage.ScyllaMySQLReturnReceipt, terminal []byte, runs ...domain.Run,
) {
	t.Helper()
	ctx := t.Context()
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	if store, err := repo.OpenMySQLExecutionForStartup(ctx, candidate.runtimeDSN, nil); err == nil {
		store.Close()
		t.Fatal("ordinary MySQL startup opened the marked ScyllaDB return database")
	}
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	intent := executionstorage.MySQLReverseRuntimeIntent{CandidateIdentitySHA256: decision.Binding.CandidateIdentitySHA256,
		AuthorizationSHA256: scyllaReverseReceiptDigest(terminal), ProcessRole: "api"}
	if store, err := repo.OpenMySQLExecutionForStartup(ctx, candidate.runtimeDSN, &intent); err == nil {
		store.Close()
		t.Fatal("a different process role reused the ScyllaDB Worker authorization")
	}
	intent.ProcessRole = "worker"
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	store, err := repo.OpenMySQLExecutionForStartup(ctx, candidate.runtimeDSN, &intent)
	if !decision.RuntimeWriterAuthorized {
		if err == nil {
			store.Close()
			t.Fatal("aborted ScyllaDB return opened a MySQL writer")
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	for _, run := range runs {
		if decision.Binding.Source.Format == executionstorage.ScyllaMySQLReverseInsightFormat {
			restored, found := store.RunProgress(run.ID)
			if !found || restored.Status != "succeeded" || restored.AdmissionState != scylladb.FixedAdmissionReleased || restored.WorkspaceCleanedAt.IsZero() {
				t.Fatal("authorized MySQL Worker could not read the original settled report Run")
			}
			continue
		}
		assertScyllaReturnFixtureRunHistory(t, store, run)
	}
	if decision.Binding.Source.Format == executionstorage.ScyllaMySQLReverseInsightFormat {
		observations, err := store.InsightExecutions(ctx, domain.AnalyticsFilter{ProjectID: f.intent.Stage.ProjectID})
		if err != nil || len(observations) != 1 || observations[0].SourceID != fixtureOriginalInsightSource || observations[0].UserID != myScyllaFixtureUser {
			t.Fatalf("activated Worker lost the frozen report observation: %v", err)
		}
		if err := store.DB.Exec("UPDATE insight_sources SET token_hash='unexpected' WHERE id=?", fixtureOriginalInsightSource).Error; err == nil {
			t.Fatal("bounded runtime acquired Insight ingestion authority")
		}
	}
	if decision.Binding.Source.Format == executionstorage.ScyllaMySQLReverseNativeIssueFormat {
		assertScyllaReturnFixtureScopedArtifacts(t, store, runs)
	}
	if err := store.DB.Exec("UPDATE projects SET name=? WHERE id=?", "Returned fixture project", f.intent.Stage.ProjectID).Error; err != nil {
		store.Close()
		t.Fatal("authorized runtime could not perform its exact bounded project write")
	}
	if err := store.DB.Exec("SELECT payload FROM " + scyllaReverseFixtureArchive + " LIMIT 1").Error; err == nil {
		store.Close()
		t.Fatal("bounded runtime can read maintenance-only native authentication evidence")
	}
	store.Close()
	var name string
	if err := candidate.admin.QueryRowContext(ctx, "SELECT name FROM projects WHERE id=?", f.intent.Stage.ProjectID).Scan(&name); err != nil ||
		name != "Returned fixture project" {
		t.Fatalf("the newly authorized bounded write was not durable: %v", err)
	}
}

func assertScyllaReturnFixtureRunHistory(t *testing.T, store *repo.Store, run domain.Run) {
	t.Helper()
	if run.Status == "cancelled" && run.WorkspaceCleanedAt.IsZero() {
		assertScyllaNeverLeasedHistory(t, store, run)
		return
	}
	restored, ok := store.RunProgress(run.ID)
	task, err := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
	if err != nil {
		t.Fatal(err)
	}
	events := store.RunnerTaskEvents(task)
	wantClock := time.Date(2026, 12, 15, 1, 2, 3, 456789123, time.UTC)
	if !ok || restored.Status != "succeeded" || restored.AdmissionState != scylladb.FixedAdmissionReleased || restored.WorkspaceCleanedAt.IsZero() ||
		restored.ExecutionContext.IssueID != run.ExecutionContext.IssueID || restored.ExecutionContext.TaskID != run.ExecutionContext.TaskID ||
		len(events) != 2 || events[0].Seq != 3 || events[1].Seq != 9 || !events[0].Ts.Equal(wantClock) ||
		!events[1].Ts.Equal(wantClock.Add(time.Nanosecond)) {
		t.Fatalf("MySQL could not read terminal Run %s and both exact Runner events", run.ID)
	}
}

func assertScyllaReturnFixtureScopedArtifacts(t *testing.T, store *repo.Store, runs []domain.Run) {
	t.Helper()
	if len(runs) != 2 {
		t.Fatal("native Issue return artifact validation requires both settled Runs")
	}
	first, second := runs[0], runs[1]
	check := func(runID string, artifact domain.Artifact) {
		t.Helper()
		restored, found := store.Artifact(runID, artifact.ID)
		if !found || restored.ID != artifact.ID || restored.RunID != runID || restored.SHA256 != artifact.SHA256 ||
			int64(len(restored.Content)) != artifact.Size || scyllaReverseReceiptDigest([]byte(restored.Content)) != artifact.SHA256 {
			t.Fatalf("MySQL lost the shared artifact ID or exact bytes in Run %s", runID)
		}
	}
	var repeated int
	for _, artifact := range first.Artifacts {
		i := slices.IndexFunc(second.Artifacts, func(other domain.Artifact) bool { return other.ID == artifact.ID })
		if i >= 0 {
			repeated++
			check(first.ID, artifact)
			check(second.ID, second.Artifacts[i])
		}
	}
	if repeated == 0 {
		t.Fatal("native Issue return fixture did not create a shared artifact ID")
	}
}

func (f mysqlScyllaHandoffFixture) scyllaReturnFixtureCommand(ctx context.Context, candidate reverseCandidateFixture,
	plan scylladb.ScyllaMySQLReversePlan, intent executionstorage.ScyllaMySQLReturnIntent, operatorDSN, auditorPassword, action string,
	sources bool, extra ...string,
) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	stage := f.intent.Stage
	args := []string{"-db-driver=mysql", "-db-action=" + action, "-db-project=" + stage.ProjectID, "-db-migration-batch=" + stage.BatchID,
		"-db-migration-source-sha256=" + stage.SourceSHA256, "-" + scyllaSourceIdentityFlag + "=" + stage.SourceIdentitySHA256,
		"-" + scyllaCandidateIdentityFlag + "=" + stage.TargetIdentitySHA256, "-" + scyllaRuntimeRoleFlag + "=" + f.intent.RuntimeRole,
		"-" + scyllaVerifiedStageFlag + "=" + f.intent.VerifiedStageSHA256, "-" + scyllaAuthorizationFlag + "=" + plan.AuthorizationSHA256,
		"-" + scyllaReverseFenceFlag + "=" + plan.FenceSHA256, "-" + scyllaReverseKeyspaceFlag + "=" + plan.Keyspace,
		"-" + scyllaReverseTypedSHAFlag + "=" + plan.SourceSHA256, "-" + scyllaReverseArchiveSHAFlag + "=" + plan.NativeEvidenceSHA256,
		"-" + scyllaReverseCandidateUUIDFlag + "=" + candidate.binding.ServerUUID, "-" + scyllaReverseCandidateDBFlag + "=" + candidate.binding.Database,
		"-" + scyllaReverseCandidateWriterFlag + "=" + candidate.binding.WriterAccount, "-" + scyllaReverseCandidateReaderFlag + "=" + candidate.binding.ReaderAccount,
		"-" + scyllaReconcileVerifiedCandidateFlag + "=" + intent.VerifiedStageSHA256,
		"-" + scyllaReturnVerifiedHistoryFlag + "=" + intent.VerifiedReconciliationSHA256, "-" + scyllaReturnAuditorFlag + "=" + intent.ScyllaAuditor,
		"-" + scyllaReturnOperatorFlag + "=" + intent.OperatorAccount, "-" + scyllaReturnRuntimeFlag + "=" + intent.RuntimeAccount}
	cmd := exec.CommandContext(ctx, f.cli.binary, append(args, scyllaReverseFixtureFormatArgs(plan, extra...)...)...)
	cmd.Dir = f.cli.workdir
	adminDSN := os.Getenv(scyllaReverseCandidateFixtureDSN)
	cmd.Env = []string{reverseMySQLReaderEnv + "=" + candidate.readerDSN}
	if action == migrationOrdinaryReturnPrepare || action == migrationFirstWriteGrantCommit {
		cmd.Env = []string{reverseMySQLHandoffEnv + "=" + operatorDSN}
	} else if !isScyllaRecommissionAction(action) && !isScyllaFirstWriteGrantAction(action) && action != migrationRecoveryVerify &&
		action != migrationActivationBaselineVerify && action != migrationOrdinaryReturnVerify {
		cmd.Env = append(cmd.Env, reverseMySQLHandoffEnv+"="+operatorDSN, scyllaReverseMySQLCandidateAdminEnv+"="+adminDSN)
	}
	if action == migrationRecoveryApply {
		cmd.Env = append(cmd.Env, recoveryRuntimeEnv+"="+candidate.runtimeDSN, recoverySeedEnv+"="+f.recoveryFixture.seed)
	}
	if action == migrationScyllaRestoreApply {
		cmd.Env = append(cmd.Env, scyllaRestorePasswordEnv+"="+os.Getenv(scyllaRestorePasswordEnv))
	}
	if action == migrationRuntimeRestoreApply || action == migrationRuntimeRestorePublish {
		cmd.Env = append(cmd.Env, runtimeRestorePasswordEnv+"="+os.Getenv(runtimeRestorePasswordEnv))
	}
	if action == migrationScyllaRecommissionAuthorize {
		cmd.Env = append(cmd.Env, scyllaRecommissionDecisionPasswordEnv+"="+os.Getenv(scyllaRecommissionDecisionPasswordEnv))
	}
	if action == migrationScyllaRecommissionWorkerCheck {
		cmd.Env = append(cmd.Env, scyllaRecommissionWorkerPasswordEnv+"="+os.Getenv(scyllaRecommissionWorkerPasswordEnv))
	}
	if sources {
		for _, setting := range f.environment(f.cli.source) {
			if action != migrationRecoveryBind && action != migrationScyllaReturnBind && action != migrationScyllaRestoreCatalog && action != migrationScyllaRecommissionCatalog &&
				strings.HasPrefix(setting, scyllaOfflineEnv+"ADMIN_PASSWORD=") {
				continue
			}
			if isScyllaRecommissionAction(action) && strings.HasPrefix(setting, scyllaOfflineVerifyPasswordEnv+"=") {
				continue
			}
			cmd.Env = append(cmd.Env, setting)
		}
		cmd.Env = append(cmd.Env, scyllaReturnAuditorPasswordEnv+"="+auditorPassword)
	}
	body, err := cmd.Output()
	var exit *exec.ExitError
	checked := string(body)
	if errors.As(err, &exit) {
		checked += string(exit.Stderr)
	}
	secrets := append(append([]string{}, f.cli.secrets...), candidate.readerDSN, operatorDSN, auditorPassword, adminDSN)
	if action == migrationRecoveryApply {
		secrets = append(secrets, candidate.runtimeDSN, f.recoveryFixture.seed)
	}
	if action == migrationScyllaRestoreApply {
		secrets = append(secrets, os.Getenv(scyllaRestorePasswordEnv))
	}
	if action == migrationRuntimeRestoreApply || action == migrationRuntimeRestorePublish {
		secrets = append(secrets, os.Getenv(runtimeRestorePasswordEnv))
	}
	if action == migrationScyllaRecommissionAuthorize {
		secrets = append(secrets, os.Getenv(scyllaRecommissionDecisionPasswordEnv))
	}
	if action == migrationScyllaRecommissionWorkerCheck {
		secrets = append(secrets, os.Getenv(scyllaRecommissionWorkerPasswordEnv))
	}
	if reverseHandoffFixtureRedactor(secrets).Replace(checked) != checked {
		return nil, errors.New("ScyllaDB return exposed a fixture credential")
	}
	if err != nil {
		return body, fmt.Errorf("ScyllaDB reverse return %s: %w: %s", action, err, checked)
	}
	return body, nil
}
