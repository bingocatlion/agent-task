// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"

	"github.com/go-sql-driver/mysql"
)

const scyllaFamilyRuntimeAuthorityFixtureEnv = "MANTIS_EXECUTION_TEST_SCYLLA_COMBINED_RUNTIME_AUTHORITY"

const (
	combinedFixtureWriter = "'family_authorizer'@'%'"
	combinedFixtureReader = "'family_auditor'@'%'"
	combinedFixtureAPI    = "'family_api'@'%'"
	combinedFixtureWorker = "'reverse_e2e_runtime'@'%'"
	combinedFixtureCAEnv  = "MANTIS_EXECUTION_TEST_SCYLLA_COMBINED_RUNTIME_SESSION_CA"
)

type scyllaCombinedFixtureRoles struct {
	candidate                               executionstorage.MySQLReverseCandidate
	intent                                  executionstorage.ScyllaMySQLFamilyRuntimeIntent
	ca                                      []byte
	writerDSN, readerDSN, apiDSN, workerDSN string
}

func prepareScyllaCombinedFixtureRoles(t *testing.T, target reverseCandidateFixture, candidate executionstorage.MySQLReverseCandidate, historySHA string) scyllaCombinedFixtureRoles {
	t.Helper()
	const writer, reader = combinedFixtureWriter, combinedFixtureReader
	const api, worker = combinedFixtureAPI, combinedFixtureWorker
	database := quoteReverseCandidateFixtureName(target.binding.Database)
	newOperator := func(name, account string) string {
		t.Helper()
		config, err := mysql.ParseDSN(target.writerDSN)
		if err != nil {
			t.Fatal("invalid isolated target fixture DSN")
		}
		config.User, config.Passwd = name, rand.Text()
		target.exec(t, "CREATE USER "+account+" IDENTIFIED BY '"+config.Passwd+"' ACCOUNT LOCK")
		target.exec(t, "GRANT SHOW DATABASES ON *.* TO "+account)
		for _, scope := range []string{database + ".*", "performance_schema.threads", "performance_schema.replication_connection_configuration"} {
			target.exec(t, "GRANT SELECT ON "+scope+" TO "+account)
		}
		return config.FormatDSN()
	}
	writerDSN := newOperator("family_authorizer", writer)
	readerDSN := newOperator("family_auditor", reader)
	candidate.WriterAccount, candidate.ReaderAccount = "family_authorizer@%", "family_auditor@%"
	journal := database + "." + executionstorage.ScyllaMySQLFamilyReturnRowsTable
	target.exec(t, "GRANT INSERT ON "+journal+" TO "+writer)
	grantOrdinaryReturnFixtureMetadata(t, target, true, writer, reader)
	runtimeConfig, err := mysql.ParseDSN(target.writerDSN)
	if err != nil {
		t.Fatal("invalid combined runtime fixture DSN")
	}
	apiPassword, workerPassword := rand.Text(), rand.Text()
	target.exec(t, "CREATE USER "+api+" IDENTIFIED BY '"+apiPassword+"' REQUIRE SSL ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+worker+" IDENTIFIED BY '"+workerPassword+"' REQUIRE SSL ACCOUNT LOCK")
	runtimeConfig.User, runtimeConfig.Passwd = "family_api", apiPassword
	apiDSN := runtimeConfig.FormatDSN()
	runtimeConfig.User, runtimeConfig.Passwd = "reverse_e2e_runtime", workerPassword
	workerDSN := runtimeConfig.FormatDSN()
	tables, err := repo.MySQLExecutionCatalogTables()
	if err != nil {
		t.Fatal(err)
	}
	runtime := executionstorage.ScyllaMySQLFamilyRuntimeIntent{RetainedHistorySHA256: historySHA,
		TLSIdentitySHA256: strings.Repeat("b", 64), APIAccount: "family_api@%", WorkerAccount: "reverse_e2e_runtime@%", CatalogTables: tables}
	var ca []byte
	if path := os.Getenv(combinedFixtureCAEnv); path != "" {
		ca, err = os.ReadFile(path)
		if err != nil {
			t.Fatal("could not read the combined runtime fixture CA")
		}
		runtime.TLSIdentitySHA256, err = executionstorage.ScyllaMySQLRuntimeTLSIdentity(apiDSN, ca)
		if err != nil {
			t.Fatal("could not identify the combined runtime fixture TLS endpoint")
		}
	}
	grants, err := executionstorage.PlanScyllaMySQLFamilyRuntimeGrants(runtime, candidate)
	if err != nil {
		t.Fatal(err)
	}
	for _, role := range []struct {
		account string
		tables  []executionstorage.ScyllaMySQLFirstWriteTableGrant
	}{{api, grants.API.Tables}, {worker, grants.Worker.Tables}} {
		for _, grant := range role.tables {
			target.exec(t, "GRANT "+strings.Join(grant.Privileges, ", ")+" ON "+database+"."+quoteReverseCandidateFixtureName(grant.Table)+" TO "+role.account)
		}
	}
	return scyllaCombinedFixtureRoles{candidate: candidate, intent: runtime, ca: ca,
		writerDSN: writerDSN, readerDSN: readerDSN, apiDSN: apiDSN, workerDSN: workerDSN}
}

func testScyllaFamilyRuntimeAuthority(t *testing.T, target reverseCandidateFixture, intent executionstorage.ScyllaMySQLFamilyReturnStageIntent,
	stageSHA, appliedSHA string, baseline executionstorage.ScyllaMySQLRetainedExecutionHistoryReceipt,
	source, lateRefusal executionstorage.ScyllaMySQLFamilyReturnSource, refused error,
) func() {
	t.Helper()
	const writer, reader, worker = combinedFixtureWriter, combinedFixtureReader, combinedFixtureWorker
	baselineBytes, err := json.Marshal(baseline)
	if err != nil {
		t.Fatal(err)
	}
	roles := prepareScyllaCombinedFixtureRoles(t, target, intent.Candidate, scyllaReverseReceiptDigest(append(baselineBytes, '\n')))
	intent.Candidate = roles.candidate
	journal := quoteReverseCandidateFixtureName(target.binding.Database) + "." + executionstorage.ScyllaMySQLFamilyReturnRowsTable
	process := func(dsn string, authorize bool, proof executionstorage.ScyllaMySQLFamilyReturnSource) (executionstorage.ScyllaMySQLFamilyRuntimeAuthority, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, target.admin)
		connection := openReverseCandidateFixture(t, dsn)
		defer connection.Close()
		return executionstorage.ProcessScyllaMySQLFamilyRuntimeAuthority(t.Context(), connection, intent, stageSHA, appliedSHA, roles.intent, authorize, proof)
	}
	target.exec(t, "ALTER USER "+writer+" ACCOUNT UNLOCK")
	target.exec(t, "GRANT UPDATE ON "+journal+" TO "+worker)
	if _, err := process(roles.writerDSN, true, source); err == nil || !strings.Contains(err.Error(), "exact locked API and Worker grants") {
		t.Fatalf("runtime authority did not identify the Worker's excess journal privilege: %v", err)
	}
	target.exec(t, "REVOKE UPDATE ON "+journal+" FROM "+worker)
	if _, err := process(roles.writerDSN, true, lateRefusal); !errors.Is(err, refused) {
		t.Fatalf("late source check did not abort authority publication: %v", err)
	}
	var terminal int
	if err := target.admin.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+journal+" WHERE slot=2").Scan(&terminal); err != nil || terminal != 0 {
		t.Fatal("failed authority publication left a terminal record")
	}
	granted, err := process(roles.writerDSN, true, source)
	if err != nil || granted.AuthorizedAt.IsZero() || granted.MaterializationSHA256 != appliedSHA || granted.RetainedHistorySHA256 != roles.intent.RetainedHistorySHA256 {
		t.Fatalf("could not commit verified combined runtime authority: %v", err)
	}
	if again, err := process(roles.writerDSN, true, source); err != nil || again != granted {
		t.Fatalf("runtime authority publisher returned a different terminal record: %v", err)
	}
	target.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if verified, err := process(roles.readerDSN, false, source); err != nil || verified != granted {
		t.Fatalf("independent runtime authority verification differs: %v", err)
	}
	target.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	return func() {
		if len(roles.ca) != 0 {
			testScyllaFamilyRuntimeSessions(t, target, granted, roles.ca, roles.apiDSN, roles.workerDSN)
		}
	}
}

func testScyllaFamilyRuntimeSessions(t *testing.T, target reverseCandidateFixture, authority executionstorage.ScyllaMySQLFamilyRuntimeAuthority,
	ca []byte, apiDSN, workerDSN string,
) {
	t.Helper()
	body, err := json.Marshal(authority)
	if err != nil {
		t.Fatal(err)
	}
	digest := scyllaReverseReceiptDigest(append(body, '\n'))
	const api, worker = "'family_api'@'%'", "'reverse_e2e_runtime'@'%'"
	target.exec(t, "ALTER USER "+api+" ACCOUNT UNLOCK")
	target.exec(t, "ALTER USER "+worker+" ACCOUNT UNLOCK")
	defer target.exec(t, "ALTER USER "+api+" ACCOUNT LOCK")
	defer target.exec(t, "ALTER USER "+worker+" ACCOUNT LOCK")
	refusal := errors.New("fixture sealed source is unavailable")
	verify := func(_ context.Context, fence string) ([]string, error) {
		if fence != authority.SourceFenceSHA256 {
			return nil, refusal
		}
		return []string{"family-root-stage", "family-child-stage", "discarded-family-run"}, nil
	}
	if store, err := repo.OpenScyllaMySQLFamilyRuntime(t.Context(), apiDSN, ca, "api", digest,
		func(context.Context, string) ([]string, error) { return nil, refusal }); !errors.Is(err, refusal) {
		if store != nil {
			store.Close()
		}
		t.Fatalf("runtime startup did not report the unavailable source: %v", err)
	}
	for _, attempt := range []struct{ name, dsn, pin string }{
		{"wrong role", workerDSN, digest}, {"wrong authority", apiDSN, strings.Repeat("b", 64)},
	} {
		if store, err := repo.OpenScyllaMySQLFamilyRuntime(t.Context(), attempt.dsn, ca, "api", attempt.pin, verify); err == nil {
			store.Close()
			t.Fatalf("runtime startup accepted %s", attempt.name)
		}
	}
	open := func(dsn, role string) *repo.Store {
		t.Helper()
		store, err := repo.OpenScyllaMySQLFamilyRuntime(t.Context(), dsn, ca, role, digest, verify)
		if err != nil {
			t.Fatalf("could not open authenticated %s runtime: %v", role, err)
		}
		t.Cleanup(func() { store.Close() })
		return store
	}
	apiStore, workerStore := open(apiDSN, "api"), open(workerDSN, "worker")
	original, err := apiStore.RunForDispatch("family-return", "family-original-dispatch", "")
	if err != nil || original.ID != "family-root-stage" || original.Status != "succeeded" {
		t.Fatalf("runtime lost original dispatch history: %v", err)
	}
	if workerStore.ScyllaMySQLRuntimeRunWritable(original.ID) || workerStore.ScyllaMySQLRuntimeRunWritable("discarded-family-run") {
		t.Fatal("the combined Worker acquired write authority over frozen history")
	}
	const workerURL = "http://127.0.0.1:54321"
	if err := workerStore.HeartbeatEngineInstance(repo.EngineInstance{InstanceID: "combined-worker-1", Role: "worker", ControlURL: workerURL}, time.Minute); err != nil {
		t.Fatalf("combined Worker heartbeat failed: %v", err)
	}
	const newRun = "combined-runtime-new-run"
	dispatch := runstore.Dispatch{ProjectID: "family-return", DispatchKey: "combined-runtime-dispatch", Fingerprint: strings.Repeat("f", 64)}
	run := domain.Run{ID: newRun, Kind: "workflow", WorkflowID: original.WorkflowID, Status: "queued",
		CreatedAt: time.Now().UTC(), ExecutionContext: domain.TelemetryContext{RunID: newRun, ProjectID: dispatch.ProjectID}}
	if _, fresh, err := apiStore.CreateDispatchedRun(run, dispatch); fresh || !errors.Is(err, projectstore.ErrProjectArchived) {
		t.Fatalf("combined API did not enforce the original project archive: %v", err)
	}
	const activeProject, revokedProject = "combined-active-project", "combined-revoked-project"
	const ownerID, runnerID = 71001, "combined-runtime-shared-runner"
	if err := apiStore.PutProject(domain.Project{ID: activeProject, Name: "Active project after return", OwnerID: ownerID}); err != nil {
		t.Fatalf("combined API could not save the active test project: %v", err)
	}
	if err := apiStore.PutProject(domain.Project{ID: revokedProject, Name: "Project with a former Runner share", OwnerID: ownerID}); err != nil {
		t.Fatalf("combined API could not save the second test project: %v", err)
	}
	if err := apiStore.RegisterRunner(domain.Runner{ID: runnerID, Name: "Combined authority fixture Runner", OwnerUserID: ownerID,
		Status: domain.RunnerStatusOnline, SharedProjectIDs: []string{activeProject, revokedProject}}, false); err != nil {
		t.Fatalf("combined API could not register a Runner: %v", err)
	}
	if _, err := target.admin.ExecContext(t.Context(), "INSERT INTO user_project_runner_prefs (user_id,project_id,default_runner_id,selection_mode) VALUES (?,?,?,''),(?,?,?,'')",
		ownerID, activeProject, runnerID, ownerID, revokedProject, runnerID); err != nil {
		t.Fatalf("could not seed the Runner preferences: %v", err)
	}
	var denied *mysql.MySQLError
	if err := workerStore.DB.Exec("DELETE FROM user_project_runner_prefs WHERE user_id=? AND project_id=?", ownerID, revokedProject).Error; !errors.As(err, &denied) || denied.Number != 1142 {
		t.Fatalf("combined Worker preference deletion did not return MySQL permission denial: %v", err)
	}
	if err := apiStore.SetRunnerSharedProjects(runnerID, ownerID, []string{activeProject}); err != nil {
		t.Fatalf("combined API could not replace the Runner shares: %v", err)
	}
	var revoked int
	if err := target.admin.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM user_project_runner_prefs WHERE user_id=? AND project_id=?", ownerID, revokedProject).Scan(&revoked); err != nil || revoked != 0 {
		t.Fatalf("Runner sharing did not remove the revoked preference: count=%d error=%v", revoked, err)
	}
	dispatch.ProjectID, run.ExecutionContext.ProjectID = activeProject, activeProject
	run.WorkflowID = ""
	if created, fresh, err := apiStore.CreateDispatchedRun(run, dispatch); err != nil || !fresh || created.ID != newRun {
		t.Fatalf("combined API did not commit a new dispatch: %v", err)
	}
	checkpointAt := time.Now().UTC()
	if _, err := workerStore.BeginWorkspaceCheckpointSave(original.ID, checkpointAt); !errors.Is(err, executionstorage.ErrScyllaMySQLRuntimeAuthority) {
		t.Fatalf("combined Worker could alter the predecessor checkpoint: %v", err)
	}
	if _, err := apiStore.BeginWorkspaceCheckpointSave(newRun, checkpointAt); !errors.As(err, &denied) || denied.Number != 1142 {
		t.Fatalf("combined API checkpoint write did not return MySQL permission denial: %v", err)
	}
	lease, err := workerStore.BeginWorkspaceCheckpointSave(newRun, checkpointAt)
	if err != nil {
		t.Fatalf("combined Worker could not claim the new workspace checkpoint: %v", err)
	}
	const checkpoint = "combined runtime checkpoint bytes"
	if err := workerStore.SaveWorkspaceCheckpointStream(newRun, lease, checkpointAt, strings.NewReader(checkpoint)); err != nil {
		t.Fatalf("combined Worker could not save the new workspace checkpoint: %v", err)
	}
	if err := workerStore.FinishWorkspaceCheckpointSave(newRun, lease, checkpointAt, checkpointAt, ""); err != nil {
		t.Fatalf("combined Worker could not release its checkpoint lease: %v", err)
	}
	apiStore.Close()
	workerStore.Close()
	apiStore, workerStore = open(apiDSN, "api"), open(workerDSN, "worker")
	defer apiStore.Close()
	defer workerStore.Close()
	if replay, err := apiStore.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint); err != nil || replay.ID != newRun {
		t.Fatalf("combined API reopen did not see the new dispatch: %v", err)
	}
	if restored, ok := workerStore.Run(original.ID); !ok || restored.ID != original.ID || restored.Status != original.Status {
		t.Fatal("combined Worker reopen lost the original Run")
	}
	if apiStore.EngineInstanceControlURL("combined-worker-1") != workerURL {
		t.Fatal("reopened API did not read the original Worker heartbeat")
	}
	if runner := apiStore.ProjectDefaultRunner(ownerID, activeProject); runner.ID != runnerID || len(runner.SharedProjectIDs) != 1 || runner.SharedProjectIDs[0] != activeProject {
		t.Fatal("reopened API lost the retained project preference or restored the revoked share")
	}
	archive, err := apiStore.OpenWorkspaceCheckpointArchive(newRun)
	if err != nil {
		t.Fatalf("reopened API could not read the preserved workspace: %v", err)
	}
	content, readErr := io.ReadAll(io.LimitReader(archive, 1024))
	if closeErr := archive.Close(); readErr != nil || closeErr != nil || string(content) != checkpoint {
		t.Fatalf("reopened API did not read the exact checkpoint bytes: %v %v", readErr, closeErr)
	}
	if err := workerStore.DeleteEngineInstance("combined-worker-1"); err != nil {
		t.Fatalf("reopened Worker could not remove its old heartbeat: %v", err)
	}
	t.Log("SCYLLA_FAMILY_MYSQL_RUNTIME_SESSIONS verified TLS, role and source refusal, original dispatch, new write and reopened stores")
	t.Log("SCYLLA_FAMILY_MYSQL_RUNTIME_CHECKPOINT verified Worker-only lease and chunks, protected history and API read after reopening")
	t.Log("SCYLLA_FAMILY_MYSQL_RUNTIME_RUNNER_SHARE verified API-only preference cleanup and retained share after reopening")
}
