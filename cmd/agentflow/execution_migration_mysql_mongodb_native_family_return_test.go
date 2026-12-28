// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/executionstorage"
	"agentflow/internal/httpapi"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	executionrunner "agentflow/internal/runner"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"

	"github.com/go-sql-driver/mysql"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func settleMySQLMongoNativeFamilyForReturn(t *testing.T, admin *mongo.Database, cli *mysqlMongoMigrationFixtureCLI,
	stage executionmongo.MySQLMongoProjectMigration, forwardReceipt []byte,
) ([]string, string) {
	ctx := t.Context()
	current := publishMySQLMongoFamilyFixtureNativeChildren(t, admin)
	rootID, nodeID := current.ExecutionContext.ParentRunID, current.ExecutionContext.ParentNodeID
	runs, err := executionmongo.OpenRunsRepo(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	store, err := executionmongo.NewFixedTargetLifecycle(runs, executionmongo.FixedTargetSettings{
		PlatformRunnerIDs: []string{current.ExecutionContext.ExecutionRunnerID}, PlatformRunLimit: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	root, ok := store.RunState(rootID)
	if !ok || root.Nodes[nodeID] == nil || root.Nodes[nodeID].ChildRunID != current.ID {
		t.Fatal("native family root lost its second attempt before settling")
	}
	if err := store.TryAcquireRunLease(current.ID, root.OwnerInstanceID, current.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	current, ok = store.RunState(current.ID)
	if !ok {
		t.Fatal("native family lost its current child before settling")
	}
	current.Status = "succeeded"
	for _, node := range current.Nodes {
		node.Status, node.Attempt = "succeeded", 1
	}
	if err := store.PutRun(current); err != nil {
		t.Fatal(err)
	}
	if err := store.ReleaseRunLease(current.ID, current.OwnerInstanceID, current.Generation); err != nil {
		t.Fatal(err)
	}
	root.Status = "succeeded"
	root.Nodes[nodeID].Status, root.Nodes[nodeID].Attempt = "succeeded", 3
	if err := store.PutRun(root); err != nil {
		t.Fatal(err)
	}
	if err := store.ReleaseRunLease(root.ID, root.OwnerInstanceID, root.Generation); err != nil {
		t.Fatal(err)
	}
	if cleaned, err := store.ClaimRunWorkspaceCleanup(root.ID, time.Now().UTC()); err != nil || !cleaned {
		t.Fatalf("native family could not settle the shared workspace: %t %v", cleaned, err)
	}
	runners, err := executionmongo.OpenRunnersRepo(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	if err := runners.DeregisterRunner(root.ExecutionContext.ExecutionRunnerID, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	var ids []string
	if err := admin.Collection("execution_run_children").Distinct(ctx, "child_run_id",
		bson.D{{Key: "_id.parent_run_id", Value: root.ID}}).Decode(&ids); err != nil || len(ids) != 2 || !slices.Contains(ids, current.ID) {
		t.Fatal("native family did not publish two independent attempt receipts")
	}
	ids = append(ids, root.ID)
	slices.Sort(ids)
	var witness executionmongo.MySQLMongoFamilyLineageReceipt
	lineage, err := cli.run(ctx, migrationMongoVerifyAction, stage, mongoMigrationInvalidFixtureSecret,
		"-"+mongoVerifyFamilyLineageFlag, "-"+mongoVerifiedStageFlag+"="+mongoReverseFixtureSHA(forwardReceipt))
	if err != nil || json.Unmarshal(lineage, &witness) != nil || witness.NativeCurrentChildren != 1 || witness.NativeHistoricalChildren != 1 {
		t.Fatalf("the independent reader did not confirm the current and historical settled family: %v", err)
	}
	return ids, mongoReverseFixtureSHA(lineage)
}

func testMySQLNativeFamilyOrdinaryReadback(t *testing.T, cli *mysqlMongoMigrationFixtureCLI, original executionmongo.MySQLMongoOfflineFamilyReturn,
	target reverseCandidateFixture, planSHA, stageSHA string,
) repo.MySQLMongoNativeFamilyReadback {
	ctx := t.Context()
	verify := func(sha string) ([]byte, error) {
		return offlineFamilyReturnFixtureCLI(t, cli, original, target, migrationMongoReverseVerify, planSHA, true,
			"-"+mongoVerifyFamilySQLReadbackFlag, "-"+mongoReverseVerifiedStageFlag+"="+sha)
	}
	if raw, err := verify(strings.Repeat("0", 64)); err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "differs from the independently verified v6 stage") {
		t.Fatalf("ordinary MySQL family readback accepted an unrelated stage receipt: %v", err)
	}
	if got, err := repo.VerifyMySQLMongoNativeFamilyReadback(ctx, target.admin, original.MySQLCandidateIntent(target.binding, planSHA), stageSHA); err == nil ||
		got.Kind != "" || !strings.Contains(err.Error(), "differs from its explicit identity") {
		t.Fatalf("ordinary MySQL family readback accepted the DBA instead of the dedicated verifier: %v", err)
	}
	first, err := verify(stageSHA)
	var receipt repo.MySQLMongoNativeFamilyReadback
	if err != nil || json.Unmarshal(first, &receipt) != nil || receipt.Kind != "mongodb-mysql-native-family-readback" || receipt.Version != 1 ||
		receipt.ProjectID != original.Stage.ProjectID || receipt.VerifiedStageSHA256 != stageSHA || len(receipt.CandidateIdentitySHA256) != 64 ||
		len(receipt.RunReadbackSHA256) != 64 || receipt.Runs != 7 || receipt.Dispatches != 2 || receipt.NativeCurrentChildren != 1 ||
		receipt.NativeHistoricalChildren != 1 || receipt.RuntimeWriterAuthorized {
		t.Fatalf("unexpected independently authenticated ordinary MySQL family readback: %+v %v", receipt, err)
	}
	if replay, err := verify(stageSHA); err != nil || !bytes.Equal(replay, first) {
		t.Fatalf("source-free ordinary MySQL family readback changed on exact replay: %v", err)
	}
	t.Log("mongo_native_family_mysql_readback=verified_without_authorization")
	return receipt
}

func testMySQLNativeFamilyHandoff(t *testing.T, cli *mysqlMongoMigrationFixtureCLI, original executionmongo.MySQLMongoOfflineFamilyReturn,
	target reverseCandidateFixture, fixtureDSN string, mongoReader *mongo.Database, planSHA, stageSHA string, readback repo.MySQLMongoNativeFamilyReadback,
) {
	target.handoffDSN = prepareMongoMySQLReverseHandoffFixture(t, target)
	const operator = "'reverse_e2e_handoff'@'%'"
	const reader = "'reverse_e2e_reader'@'%'"
	target.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+operator+" ACCOUNT UNLOCK")
	authorize := func(action, sha string, noSources bool) ([]byte, error) {
		return offlineFamilyReturnFixtureCLI(t, cli, original, target, action, planSHA, noSources,
			"-"+mongoReverseVerifiedStageFlag+"="+stageSHA,
			"-"+mongoReverseTargetOperatorFlag+"=reverse_e2e_handoff@%",
			"-"+mongoReverseTargetRuntimeFlag+"=reverse_e2e_runtime@%",
			"-"+mongoNativeFamilyReadbackSHAFlag+"="+sha)
	}
	wrongSHA := strings.Repeat("0", 64)
	if raw, err := authorize(migrationMongoReverseAuthorize, wrongSHA, false); err == nil || len(raw) != 0 ||
		!strings.Contains(err.Error(), "differs from the independently verified ordinary SQL readback") {
		t.Fatalf("v6 handoff accepted a different ordinary SQL projection: %v", err)
	}
	if raw, err := authorize(migrationMongoReverseAuthorize, readback.RunReadbackSHA256, true); err == nil || len(raw) != 0 {
		t.Fatal("a new v6 handoff accepted unavailable frozen sources")
	}
	assertMongoMySQLHandoffCount(t, target, 0)

	first, err := authorize(migrationMongoReverseAuthorize, readback.RunReadbackSHA256, false)
	var receipt executionstorage.MongoMySQLReverseHandoffReceipt
	if err != nil || json.Unmarshal(first, &receipt) != nil || !receipt.RuntimeWriterAuthorized ||
		receipt.Scope != "isolated-native-family-project-worker" || receipt.State != "authorized" ||
		receipt.NativeFamilyReadbackSHA256 != readback.RunReadbackSHA256 || receipt.VerifiedStageSHA256 != stageSHA ||
		receipt.CandidateIdentitySHA256 != readback.CandidateIdentitySHA256 || receipt.Source.ProjectID != readback.ProjectID {
		t.Fatalf("did not obtain the exact source-bound v6 authorization receipt: %v", err)
	}
	if replay, err := authorize(migrationMongoReverseAuthorize, readback.RunReadbackSHA256, true); err != nil || !bytes.Equal(first, replay) {
		t.Fatalf("v6 handoff did not reconcile the original decision without sources: %v", err)
	}
	if raw, err := authorize(migrationMongoReverseAbort, readback.RunReadbackSHA256, true); err == nil || len(raw) != 0 {
		t.Fatal("v6 handoff accepted an abort after authorization")
	}
	assertMongoMySQLHandoffCount(t, target, 1)
	target.exec(t, "ALTER USER "+operator+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")

	if verified, err := authorize(migrationMongoReverseHandoffVerify, readback.RunReadbackSHA256, true); err != nil || !bytes.Equal(first, verified) {
		t.Fatalf("the independent reader did not verify the exact v6 authorization: %v", err)
	}
	var locked string
	if err := target.admin.QueryRowContext(t.Context(), "SELECT account_locked FROM mysql.user WHERE User='reverse_e2e_runtime' AND Host='%'").
		Scan(&locked); err != nil || locked != "Y" {
		t.Fatal("v6 authorization changed the dedicated runtime account lock")
	}
	testMySQLNativeFamilyLegacyRuntimeRejected(t, target, receipt, mongoReverseFixtureSHA(first))
	t.Log("mongo_native_family_sql_handoff=authorized_and_verified_with_runtime_locked")
	api := testMySQLNativeFamilyAPIAuthority(t, cli, target, original, planSHA, stageSHA, readback.RunReadbackSHA256, first)
	t.Log("mongo_native_family_sql_api_authority=separate_decision_verified_with_accounts_locked")
	testMySQLNativeFamilyRuntimeStartup(t, target, cli, fixtureDSN, mongoReader, original, planSHA, receipt, mongoReverseFixtureSHA(first), api)
}

func testMySQLNativeFamilyRuntimeStartup(t *testing.T, target reverseCandidateFixture, cli *mysqlMongoMigrationFixtureCLI, fixtureDSN string,
	mongoReader *mongo.Database, original executionmongo.MySQLMongoOfflineFamilyReturn, planSHA string,
	receipt executionstorage.MongoMySQLReverseHandoffReceipt, authorizationSHA string, api mysqlNativeFamilyAPIFixture,
) {
	ctx := t.Context()
	const reader = "'reverse_e2e_reader'@'%'"
	const runtimeAccount = "'reverse_e2e_runtime'@'%'"
	database := quoteReverseCandidateFixtureName(target.binding.Database)
	target.exec(t, executionstorage.MongoMySQLLiveFamilyAttemptsDDL)
	target.exec(t, "REVOKE UPDATE (name) ON "+database+".projects FROM "+runtimeAccount)
	for table, privileges := range executionstorage.MongoMySQLNativeFamilyWorkerGrants() {
		target.exec(t, "GRANT "+strings.Join(privileges, ", ")+" ON "+database+"."+quoteReverseCandidateFixtureName(table)+" TO "+runtimeAccount)
	}
	target.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+runtimeAccount+" ACCOUNT UNLOCK")
	defer func() {
		target.exec(t, "ALTER USER "+runtimeAccount+" ACCOUNT LOCK")
		target.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	}()
	sourceSQL := guardedBatchMySQL(t, cli.source)
	defer sourceSQL.Close()
	sources := func(ctx context.Context, consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error) error {
		return executionmongo.WithMySQLMongoOfflineFamilyReturn(ctx, mongoReader, sourceSQL, original, planSHA, consume)
	}
	intent := executionstorage.MongoMySQLNativeFamilyRuntimeIntent{
		ProjectID: receipt.Source.ProjectID, CandidateIdentitySHA256: receipt.CandidateIdentitySHA256,
		AuthorizationSHA256: authorizationSHA, ProcessRole: "worker",
	}
	reject := func(config executionstorage.MongoMySQLNativeFamilyRuntimeIntent, want string) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, target.admin)
		opened, _, err := repo.OpenMySQLNativeFamilyWorker(ctx, target.runtimeDSN, config, sources)
		if opened != nil {
			opened.Close()
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("dedicated MySQL Worker did not reject the invalid startup: %v", err)
		}
	}
	wrong := intent
	wrong.ProjectID = "unrelated-native-family-project"
	reject(wrong, "exact authorized Worker account, candidate and project")
	wrong = intent
	wrong.AuthorizationSHA256 = strings.Repeat("0", 64)
	reject(wrong, "exact authorized Worker account, candidate and project")
	wrong = intent
	wrong.ProcessRole = "api"
	reject(wrong, "exact authorized Worker account, candidate and project")
	target.exec(t, "REVOKE INSERT ON "+database+"."+executionstorage.MongoMySQLLiveFamilyAttemptsTable+" FROM "+runtimeAccount)
	reject(intent, "missing required Worker table privileges")
	target.exec(t, "GRANT INSERT ON "+database+"."+executionstorage.MongoMySQLLiveFamilyAttemptsTable+" TO "+runtimeAccount)
	target.exec(t, "GRANT UPDATE ON "+database+".projects TO "+runtimeAccount)
	reject(intent, "privileges outside its operation role")
	target.exec(t, "REVOKE UPDATE ON "+database+".projects FROM "+runtimeAccount)

	awaitReverseCandidateFixtureClients(t, target.admin)
	store, lifecycle, err := repo.OpenMySQLNativeFamilyWorker(ctx, target.runtimeDSN, intent, sources)
	if err != nil || store == nil || lifecycle == nil || !lifecycle.RequiresDispatchKey() {
		t.Fatalf("could not open the exact dedicated native-family Worker store: %v", err)
	}
	defer store.Close()
	assertMySQLNativeFamilyWorkerCatalogReadLocks(t, store, intent.ProjectID)
	const workerID = "v6-dedicated-mysql-worker"
	if err := store.HeartbeatEngineInstance(repo.EngineInstance{InstanceID: workerID, Role: "worker", WorkspaceHost: "native-family-fixture"}, time.Minute); err != nil {
		t.Fatalf("dedicated Worker could not write its normal heartbeat: %v", err)
	}
	var role string
	if err := target.admin.QueryRowContext(ctx, "SELECT role FROM engine_instances WHERE instance_id=?", workerID).Scan(&role); err != nil || role != "worker" {
		t.Fatal("independent SQL reader did not observe the dedicated Worker heartbeat")
	}
	if err := store.DeleteEngineInstance(workerID); err != nil {
		t.Fatalf("dedicated Worker could not clear its lease record: %v", err)
	}
	t.Log("mongo_native_family_sql_runtime_session=dedicated_worker_project_and_grants_verified")
	store.Close()
	if err := sourceSQL.Close(); err != nil {
		t.Fatal("close the original MySQL fixture reader")
	}
	runMySQLNativeFamilyWorkerProcess(t, target, cli, fixtureDSN, mysqlNativeFamilyWorkerPlan{
		Version: 1, CandidateIdentitySHA256: receipt.CandidateIdentitySHA256, AuthorizationSHA256: authorizationSHA,
		ReturnPlanSHA256: planSHA, Source: original, APIAuthorizationSHA256: api.digest,
	}, api)
	t.Log("mongo_native_family_sql_worker_process=started_renewed_and_removed_heartbeat")
	t.Log("mongo_native_family_sql_worker_business=real_runner_original_run_approved")
}

func assertMySQLNativeFamilyWorkerCatalogReadLocks(t *testing.T, store *repo.Store, project string) {
	t.Helper()
	ctx := t.Context()
	db, err := store.DB.DB()
	if err != nil {
		t.Fatal("open dedicated Worker SQL connection")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal("start dedicated Worker lock verification")
	}
	defer tx.Rollback()
	var id string
	err = tx.QueryRowContext(ctx, "SELECT id FROM projects WHERE id=? FOR UPDATE", project).Scan(&id)
	var denied *mysql.MySQLError
	if !errors.As(err, &denied) || (denied.Number != 1142 && denied.Number != 1143) {
		t.Fatalf("Worker's exclusive project locking must fail without write grants: %v", err)
	}
	if err := tx.QueryRowContext(ctx, "SELECT id FROM projects WHERE id=? FOR SHARE", project).Scan(&id); err != nil || id != project {
		t.Fatalf("Worker could not protect its existing project with a shared lock: %v", err)
	}
}

func runMySQLNativeFamilyWorkerProcess(t *testing.T, target reverseCandidateFixture, cli *mysqlMongoMigrationFixtureCLI, fixtureDSN string,
	plan mysqlNativeFamilyWorkerPlan, api mysqlNativeFamilyAPIFixture,
) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	const instanceID = "v6-dedicated-mysql-worker-process"
	workspaces := t.TempDir()
	planPath := filepath.Join(workspaces, "worker.json")
	writePlan := func(plan mysqlNativeFamilyWorkerPlan) {
		t.Helper()
		body, err := json.Marshal(plan)
		if err != nil || os.WriteFile(planPath, body, 0600) != nil {
			t.Fatal("write isolated dedicated Worker plan")
		}
	}
	secret := rand.Text()
	controlToken := rand.Text()
	command := func(role string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, cli.binary, "-db-driver=mysql", "-role="+role, "-addr=127.0.0.1:0", "-workspaces="+workspaces)
		cmd.Dir, cmd.WaitDelay = cli.workdir, 2*time.Second
		cmd.Env = []string{mysqlNativeFamilyWorkerDSNEnv + "=" + target.runtimeDSN, mysqlNativeFamilyWorkerPlanEnv + "=" + planPath,
			mongoMigrationSourceEnv + "=" + cli.source, mongoMigrationReaderEnv + "=" + cli.reader,
			"AGENTFLOW_SESSION_SECRET=" + secret, "AGENTFLOW_CONTROL_TOKEN=" + controlToken, "AGENTFLOW_INSTANCE_ID=" + instanceID,
			"AGENTFLOW_RUN_LEASE_TTL=6s", "AGENTFLOW_DRAIN_TIMEOUT=2s", "AGENTFLOW_SCHEDULER_ENABLED=false"}
		return cmd
	}
	redact := reverseHandoffFixtureRedactor([]string{target.runtimeDSN, cli.source, cli.reader, secret, controlToken})
	reject := func(cmd *exec.Cmd, want string) {
		t.Helper()
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 || !bytes.Contains(out, []byte(want)) {
			t.Fatalf("dedicated Worker binary did not refuse an invalid startup: %v %s", err, redact.Replace(string(out)))
		}
		assertNoMySQLNativeFamilyWorkerInstance(t, target.admin, instanceID)
	}
	writePlan(plan)
	reject(command("api"), "requires a dedicated -role worker process")
	unprotected := command("worker")
	unprotected.Env = append(unprotected.Env, "AGENTFLOW_CONTROL_TOKEN=")
	reject(unprotected, "requires AGENTFLOW_CONTROL_TOKEN")
	ambiguous := command("worker")
	ambiguous.Env = append(ambiguous.Env, "AGENTFLOW_MYSQL_DSN="+target.runtimeDSN)
	reject(ambiguous, "requires a dedicated process with only its dedicated runtime and source settings")
	wrong := plan
	wrong.AuthorizationSHA256 = strings.Repeat("0", 64)
	writePlan(wrong)
	reject(command("worker"), "exact authorized Worker account, candidate and project")

	writePlan(plan)
	awaitReverseCandidateFixtureClients(t, target.admin)
	t.Log("mongo_family_worker_start_phase=invalid-start-refused")
	worker := command("worker")
	var output bytes.Buffer
	worker.Stdout, worker.Stderr = &output, &output
	if err := worker.Start(); err != nil {
		t.Fatalf("start dedicated mantis-execution Worker: %v", err)
	}
	t.Log("mongo_family_worker_start_phase=process-started")
	done := make(chan error, 1)
	go func() { done <- worker.Wait() }()
	finished := false
	defer func() {
		if !finished {
			_ = worker.Process.Kill()
			<-done
		}
	}()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var initial time.Time
	var controlURL string
	for {
		var observed time.Time
		err := target.admin.QueryRowContext(ctx, `SELECT heartbeat_at, control_url FROM engine_instances
			WHERE instance_id = ? AND role = 'worker' AND lease_until > UTC_TIMESTAMP()`, instanceID).Scan(&observed, &controlURL)
		if err == nil {
			if initial.IsZero() {
				initial = observed
				t.Log("mongo_family_worker_start_phase=heartbeat-observed")
			} else if observed.After(initial) {
				break
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("inspect dedicated Worker heartbeat: %v", err)
		}
		select {
		case err := <-done:
			finished = true
			t.Logf("mongo_family_worker_start_failure=%s", mysqlNativeFamilyWorkerStartFailure(output.String()))
			t.Fatalf("dedicated Worker exited before renewing its heartbeat: %v %s", err, redact.Replace(output.String()))
		case <-ctx.Done():
			t.Log("mongo_family_worker_start_failure=heartbeat-timeout")
			t.Fatal("dedicated Worker did not write and renew its heartbeat")
		case <-tick.C:
		}
	}
	t.Log("mongo_family_worker_start_phase=heartbeat-renewed")
	if !strings.HasPrefix(controlURL, "http://127.0.0.1:") || strings.HasSuffix(controlURL, ":0") {
		t.Fatal("dedicated Worker did not publish its bound loopback control address")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, controlURL+"/api/health", nil)
	if err != nil {
		t.Fatal("construct the dedicated Worker health request")
	}
	response, err := (&http.Client{Timeout: 3 * time.Second}).Do(request)
	if err != nil {
		t.Fatalf("dedicated Worker health endpoint: %v", err)
	}
	defer response.Body.Close()
	var health struct {
		Status string
		Role   string
	}
	if response.StatusCode != http.StatusOK || json.NewDecoder(response.Body).Decode(&health) != nil ||
		health.Status != "ok" || health.Role != "worker" {
		t.Fatal("dedicated Worker did not serve its live health endpoint")
	}
	t.Log("mongo_family_worker_start_phase=health-verified")
	request, err = http.NewRequestWithContext(ctx, http.MethodPost, controlURL+"/internal/runs/nonexistent/interrupt", nil)
	if err != nil {
		t.Fatal("construct the dedicated Worker control request")
	}
	denied, err := (&http.Client{Timeout: 3 * time.Second}).Do(request)
	if err != nil {
		t.Fatalf("dedicated Worker control endpoint: %v", err)
	}
	denied.Body.Close()
	if denied.StatusCode != http.StatusUnauthorized {
		t.Fatal("dedicated Worker control endpoint accepted an unauthenticated mutation request")
	}
	t.Log("mongo_native_family_sql_worker_business_phase=worker-ready")
	testMySQLNativeFamilyAPIProcess(t, ctx, target, cli, api, plan, fixtureDSN, instanceID, controlToken)
	t.Log("mongo_native_family_sql_api_runtime=dedicated_process_and_worker_coexistence_verified")
	if err := worker.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("stop dedicated mantis-execution Worker: %v", err)
	}
	err = <-done
	finished = true
	if err != nil {
		t.Fatalf("dedicated mantis-execution Worker did not drain cleanly: %v %s", err, redact.Replace(output.String()))
	}
	if text := output.String(); redact.Replace(text) != text {
		t.Fatal("dedicated mantis-execution Worker printed fixture secrets")
	}
	assertNoMySQLNativeFamilyWorkerInstance(t, target.admin, instanceID)
}

// The fixture store provisions the initial catalog and reads outcomes. All
// task and approval operations below go through the dedicated API process.
func verifyMySQLNativeFamilyWorkerBusiness(t *testing.T, ctx context.Context, fixtureDSN, url, project, instanceID string) {
	store, err := repo.OpenMySQLExecution(ctx, fixtureDSN)
	if err != nil {
		t.Fatal("open isolated MySQL fixture catalog")
	}
	defer store.Close()
	publishMySQLNativeFamilyFixtureWorkflows(t, store, project, true)
	t.Log("mongo_native_family_sql_worker_business_phase=catalog-published")
	const approverLogin = "native-family-fixture-owner"
	approver, exists := store.User(myMongoFixtureUser)
	if !exists {
		approver = domain.User{ID: myMongoFixtureUser, LoginName: approverLogin}
		if err := store.PutUser(approver); err != nil {
			t.Fatal("install the isolated project owner account")
		}
	}
	token := "af_test_" + rand.Text()
	digest := sha256.Sum256([]byte(token))
	if err := store.PutAPIToken(domain.APIToken{ID: "native-family-approval", UserID: approver.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
		t.Fatal("install the isolated owner approval credential")
	}
	var bind struct{ Code string }
	if status := mysqlNativeFamilyBusinessCall(t, ctx, url, token, http.MethodPost, "/api/runners/bind-codes", nil, &bind, http.StatusOK); status != http.StatusOK || bind.Code == "" {
		t.Fatalf("dedicated API did not issue a project owner Runner bind code: HTTP %d", status)
	}
	runnerID, stopRunner := startMySQLNativeFamilyRunnerDaemon(t, ctx, store, url, bind.Code)
	defer stopRunner()
	t.Log("mongo_native_family_sql_worker_business_phase=runner-registered")
	share := map[string][]string{"projectIds": {project}}
	sharePath := "/api/runners/" + runnerID + "/shared-projects"
	if status := mysqlNativeFamilyBusinessCall(t, ctx, url, token, http.MethodPut, sharePath, share, nil, http.StatusOK); status != http.StatusOK {
		t.Fatalf("dedicated API did not commit Runner sharing in the authorized project: HTTP %d", status)
	}
	t.Log("mongo_native_family_sql_worker_business_phase=runner-shared")

	dispatch := map[string]string{
		"projectId": project, "workflowId": mysqlFamilyRoot, "runnerId": runnerID,
		"input": "fixture", "dispatchKey": "sql-family-dedicated-worker-dispatch",
	}
	foreign := map[string]string{
		"projectId": "different-native-family-project", "workflowId": mysqlFamilyRoot, "runnerId": runnerID,
		"input": "fixture", "dispatchKey": "sql-family-cross-project-dispatch",
	}
	if status := mysqlNativeFamilyBusinessCall(t, ctx, url, token, http.MethodPost, "/api/runs/dispatch", foreign, nil, http.StatusForbidden); status != http.StatusForbidden {
		t.Fatalf("dedicated API accepted a dispatch outside its project: HTTP %d", status)
	}
	var original domain.Run
	status := mysqlNativeFamilyBusinessCall(t, ctx, url, token, http.MethodPost, "/api/runs/dispatch", dispatch, &original, http.StatusCreated)
	if status != http.StatusCreated || original.ID == "" || original.ExecutionContext.ProjectID != project {
		t.Fatalf("dedicated API did not persist the original dispatch: HTTP %d", status)
	}
	t.Log("mongo_native_family_sql_worker_business_phase=dispatch-written")
	var replayed domain.Run
	status = mysqlNativeFamilyBusinessCall(t, ctx, url, token, http.MethodPost, "/api/runs/dispatch", dispatch, &replayed, http.StatusCreated)
	if status != http.StatusCreated || replayed.ID != original.ID {
		t.Fatalf("dedicated API replay did not return the original Run: HTTP %d", status)
	}
	t.Log("mongo_native_family_sql_worker_business_phase=dispatch-replayed")
	middleID := runstore.NativeRunnerChildRunID(original.ID, mysqlFamilyDelegate, 1)
	leafID := runstore.NativeRunnerChildRunID(middleID, mysqlFamilyDelegate, 1)
	defer func() {
		if t.Failed() {
			reportMySQLNativeFamilyFixtureProgress(t, store, original.ID, middleID, leafID)
		}
	}()
	childWaiting := awaitMySQLNativeFamilyFixtureRun(t, ctx, store, leafID, "waiting", mysqlFamilyGate, "waiting_approval", false, original.ID)
	t.Log("mongo_native_family_sql_worker_business_phase=child-waiting-approval")
	childGate := childWaiting.Nodes[mysqlFamilyGate]
	childDecision := domain.HumanDecision{NodeID: childGate.NodeID, Context: "native child approved through the dedicated API",
		Expected: &domain.NodeDecisionExpectation{Status: childGate.Status, Attempt: childGate.Attempt, ReworkCount: childGate.ReworkCount}}
	stale := childDecision
	stale.Expected = &domain.NodeDecisionExpectation{Status: childGate.Status, Attempt: childGate.Attempt + 1, ReworkCount: childGate.ReworkCount}
	if result := mysqlNativeFamilyApproveRequest(t, ctx, url, token, leafID, stale); result != http.StatusConflict {
		t.Fatalf("dedicated API accepted the wrong child gate attempt: HTTP %d", result)
	}
	if result := mysqlNativeFamilyApproveRequest(t, ctx, url, "", leafID, childDecision); result != http.StatusUnauthorized {
		t.Fatalf("dedicated API did not reject anonymous child approval: HTTP %d", result)
	}
	t.Log("mongo_native_family_sql_worker_business_phase=child-stale-rejected")
	childWaiting = awaitMySQLNativeFamilyFixtureRun(t, ctx, store, leafID, "waiting", mysqlFamilyGate, "waiting_approval", true)
	if result := mysqlNativeFamilyApproveRequest(t, ctx, url, token, leafID, childDecision); result != http.StatusOK {
		t.Fatalf("dedicated API did not accept the owner's child approval: HTTP %d", result)
	}
	if result := mysqlNativeFamilyApproveRequest(t, ctx, url, token, leafID, childDecision); result != http.StatusConflict {
		t.Fatalf("dedicated API accepted the completed child gate again: HTTP %d", result)
	}
	t.Log("mongo_native_family_sql_worker_business_phase=child-owner-approved")
	childDone := awaitMySQLNativeFamilyFixtureRun(t, ctx, store, leafID, "succeeded", mysqlFamilyGate, "succeeded", false)
	childApproval := childDone.Nodes[mysqlFamilyGate].Approval
	if childDone.Generation <= childWaiting.Generation || childApproval == nil || childApproval.UserID != approver.ID ||
		childApproval.Login != approver.LoginName || childApproval.Attempt != childGate.Attempt {
		t.Fatal("child approval did not settle under the next dedicated Worker generation")
	}
	assertMySQLNativeFamilyApprovalArtifact(t, ctx, store, childDone, childGate, childDecision.Context)
	t.Log("mongo_native_family_sql_worker_business_phase=child-settled")
	waiting := awaitMySQLNativeFamilyFixtureRun(t, ctx, store, original.ID, "waiting", mysqlFamilyGate, "waiting_approval", false)
	t.Log("mongo_native_family_sql_worker_business_phase=waiting-approval")
	gate := waiting.Nodes[mysqlFamilyGate]
	decision := domain.HumanDecision{NodeID: gate.NodeID, Context: "dedicated Worker business fixture approval",
		Expected: &domain.NodeDecisionExpectation{Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount}}
	if result := mysqlNativeFamilyApproveRequest(t, ctx, url, token, original.ID, decision); result != http.StatusOK {
		t.Fatalf("dedicated API did not accept the owner's approval: HTTP %d", result)
	}

	t.Log("mongo_native_family_sql_worker_business_phase=owner-approved")
	final := awaitMySQLNativeFamilyFixtureRun(t, ctx, store, original.ID, "succeeded", mysqlFamilyFinalize, "succeeded", false)
	t.Log("mongo_native_family_sql_worker_business_phase=original-settled")
	var view domain.Run
	if status := mysqlNativeFamilyBusinessCall(t, ctx, url, token, http.MethodGet, "/api/runs/"+original.ID, nil, &view, http.StatusOK); status != http.StatusOK ||
		view.ID != original.ID || view.Status != "succeeded" || view.Nodes[mysqlFamilyGate] == nil ||
		view.Nodes[mysqlFamilyGate].Approval == nil || view.Nodes[mysqlFamilyGate].Approval.UserID != approver.ID {
		t.Fatalf("dedicated API readback lost the original Run or its approval: HTTP %d", status)
	}
	middle, err := store.RunWithNodes(middleID)
	if err != nil {
		t.Fatal("read the dedicated Worker's nested workflow")
	}
	leaf, err := store.RunWithNodes(leafID)
	if err != nil {
		t.Fatal("read the dedicated Worker's Runner leaf")
	}
	approval := final.Nodes[mysqlFamilyGate].Approval
	if !final.ConcurrencyExempt || !middle.ConcurrencyExempt || !leaf.ConcurrencyExempt {
		t.Fatal("the original run family did not retain the owned Runner admission bucket")
	}
	if final.Generation <= waiting.Generation || approval == nil || approval.UserID != approver.ID ||
		approval.Login != approver.LoginName || approval.Attempt != gate.Attempt ||
		final.Nodes[mysqlFamilyDelegate].ChildRunID != middleID || middle.Nodes[mysqlFamilyDelegate].ChildRunID != leafID ||
		middle.Status != "succeeded" || leaf.Status != "succeeded" || leaf.ExecutionContext.WorkspaceRunID != original.ID {
		t.Fatal("SQL readback did not preserve the original dispatch, nested links and owner approval")
	}
	assertMySQLNativeFamilyApprovalArtifact(t, ctx, store, final, gate, decision.Context)
	expected := map[string]string{mysqlFamilyPrepare: original.ID, mysqlFamilyCheck: leafID, mysqlFamilyFinalize: original.ID}
	seen := make(map[string]bool, len(expected))
	for _, task := range store.RunnerTasks() {
		if expected[task.NodeID] != task.RunID || task.RunID == "" || task.RunnerID != runnerID {
			continue
		}
		if seen[task.NodeID] || task.Provider != "terminal" || task.Status != domain.RunnerTaskSuccess || task.Attempt != 1 ||
			task.Workspace != "runs/"+original.ID+"/workspace" {
			t.Fatal("real Runner task did not execute once in the original workspace")
		}
		if (task.NodeID == mysqlFamilyCheck || task.NodeID == mysqlFamilyFinalize) && !strings.Contains(task.Result, mysqlFamilyWitness) {
			t.Fatal("real Runner task did not read the original workspace file")
		}
		if task.NodeID == mysqlFamilyCheck && (task.ExecutionLeaseOwner != instanceID ||
			task.ExecutionLeaseGeneration <= 0 || task.ExecutionNodeAttempt != 1) {
			t.Fatal("nested Runner result lacks the dedicated Worker lease")
		}
		seen[task.NodeID] = true
	}
	if len(seen) != len(expected) {
		t.Fatal("SQL readback did not find all real Runner tasks")
	}
	t.Log("mongo_native_family_sql_worker_business_phase=runner-results")
}

func reportMySQLNativeFamilyFixtureProgress(t *testing.T, store *repo.Store, rootID, middleID, leafID string) {
	t.Helper()
	state := func(status string) string {
		switch status {
		case "":
			return "missing"
		case "queued", "leased", "pending", "pending_input", "running", "waiting", "waiting_approval",
			"success", "succeeded", "failed", "canceled", "cancelled", "expired", "skipped":
			return status
		default:
			return "other"
		}
	}
	tasks := store.RunnerTasks()
	for _, entry := range []struct{ role, id, node string }{
		{"root", rootID, mysqlFamilyPrepare},
		{"delegate", rootID, mysqlFamilyDelegate},
		{"middle", middleID, mysqlFamilyDelegate},
		{"leaf", leafID, mysqlFamilyCheck},
	} {
		run, _ := store.RunState(entry.id)
		var nodeStatus, reason string
		if node := run.Nodes[entry.node]; node != nil {
			nodeStatus = node.Status
			reason = node.Error
		}
		taskStatus := ""
		for _, task := range tasks {
			if task.RunID == entry.id && task.NodeID == entry.node {
				taskStatus = task.Status
				break
			}
		}
		t.Logf("mongo_family_api_business_progress=%s:%s:%s:%s generation=%d reason=%s",
			entry.role, state(run.Status), state(nodeStatus), state(taskStatus), run.Generation, mysqlNativeFamilyNodeFailure(reason))
	}
}

func mysqlNativeFamilyNodeFailure(message string) string {
	switch {
	case message == "":
		return "none"
	case strings.Contains(message, runstore.ErrRunChildConflict.Error()):
		return "child_conflict"
	case strings.Contains(message, runstore.ErrRunLeaseLost.Error()):
		return "run_lease"
	case strings.Contains(message, "child LOOP requires the active parent lease and frozen sandbox"):
		return "parent_lease_or_sandbox"
	case strings.Contains(message, "当前项目可用的子 LOOP 不存在"):
		return "child_definition_missing"
	case strings.Contains(message, "fixed Runner feature") || strings.Contains(message, engine.ErrFixedRunnerFeatureUnavailable.Error()):
		return "runner_requirements"
	default:
		return mysqlNativeFamilyBusinessError("", message)
	}
}

func mysqlNativeFamilyApproveRequest(t *testing.T, ctx context.Context, url, token, runID string, decision domain.HumanDecision) int {
	return mysqlNativeFamilyBusinessCall(t, ctx, url, token, http.MethodPost, "/api/runs/"+runID+"/approve", decision, nil, http.StatusOK)
}

func mysqlNativeFamilyBusinessCall(t *testing.T, ctx context.Context, url, token, method, path string, input, output any, expected int) int {
	t.Helper()
	body, err := json.Marshal(input)
	if err != nil {
		t.Fatal("encode scoped execution API request")
	}
	req, err := http.NewRequestWithContext(ctx, method, url+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal("construct scoped execution API request")
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := (&http.Client{Timeout: 8 * time.Second}).Do(req)
	if err != nil {
		t.Fatal("scoped execution API request did not reach the control plane")
	}
	defer res.Body.Close()
	if output != nil && res.StatusCode == expected && json.NewDecoder(res.Body).Decode(output) != nil {
		t.Fatal("decode scoped execution API response")
	}
	if res.StatusCode != expected {
		var reply struct {
			Error string `json:"error"`
			Code  string `json:"code"`
		}
		_ = json.NewDecoder(io.LimitReader(res.Body, 16<<10)).Decode(&reply)
		t.Logf("mongo_family_api_business_http=%d:%s", res.StatusCode, mysqlNativeFamilyBusinessError(reply.Code, reply.Error))
	}
	return res.StatusCode
}

// Emit only fixed labels to the downloadable CI verdict, even if a child log contains connection details.
func mysqlNativeFamilyWorkerStartFailure(log string) string {
	switch {
	case strings.Contains(log, "error 1142"), strings.Contains(log, "error 1143"):
		return "sql-permission"
	case strings.Contains(log, "error 1045"), strings.Contains(log, "account is locked"):
		return "sql-account"
	case strings.Contains(log, "error 1205"), strings.Contains(log, "error 1213"):
		return "sql-lock"
	case strings.Contains(log, "exact authorized Worker"), strings.Contains(log, "exact project"),
		strings.Contains(log, "source proof"), strings.Contains(log, "readback"):
		return "authority"
	case strings.Contains(log, "database connection or request failed"), strings.Contains(log, "dial tcp"),
		strings.Contains(log, "connection refused"):
		return "database"
	case strings.Contains(log, "address already in use"), strings.Contains(log, "listen tcp"):
		return "control-listener"
	case strings.Contains(log, "panic:"), strings.Contains(log, "fatal error:"):
		return "process-panic"
	case strings.Contains(log, "context deadline exceeded"):
		return "startup-timeout"
	default:
		return "other"
	}
}

func mysqlNativeFamilyBusinessError(code, message string) string {
	switch code {
	case "runner_denied", "runner_offline", "fixed_dispatch_required", "repository_required":
		return code
	}
	switch {
	case strings.Contains(message, "1142"), strings.Contains(message, "1143"):
		return "sql_permission"
	case strings.Contains(message, "1213"), strings.Contains(message, "1205"):
		return "sql_lock"
	case strings.Contains(message, "run lease"):
		return "run_lease"
	case strings.Contains(message, "exact project"):
		return "authority"
	case strings.Contains(message, "archived"):
		return "project_archived"
	default:
		return "other"
	}
}

func assertMySQLNativeFamilyApprovalArtifact(t *testing.T, ctx context.Context, store *repo.Store,
	run domain.Run, gate *domain.NodeRun, note string,
) {
	t.Helper()
	approval := slices.IndexFunc(run.Artifacts, func(artifact domain.Artifact) bool {
		return artifact.Name == "decision" && artifact.NodeID == gate.NodeID && artifact.Attempt == gate.Attempt
	})
	if approval < 0 {
		t.Fatal("SQL readback did not find the approval artifact on the approved run")
	}
	_, body, err := store.OpenArtifactContent(ctx, run.ID, run.Artifacts[approval].ID)
	if err != nil {
		t.Fatal("read the approved Run's decision artifact")
	}
	defer body.Close()
	value, err := io.ReadAll(body)
	if err != nil || !bytes.Contains(value, []byte(note)) {
		t.Fatal("SQL readback did not find the submitted approval context")
	}
}

func awaitMySQLNativeFamilyFixtureRun(t *testing.T, parent context.Context, store *repo.Store, runID, status, nodeID, nodeStatus string,
	requireReleasedLease bool, ancestorIDs ...string,
) domain.Run {
	ctx, cancel := context.WithTimeout(parent, 25*time.Second)
	defer cancel()
	ticker := time.NewTicker(75 * time.Millisecond)
	defer ticker.Stop()
	for {
		run, _ := store.RunState(runID)
		node := run.Nodes[nodeID]
		if run.Status == status && node != nil && node.Status == nodeStatus &&
			(!requireReleasedLease || run.OwnerInstanceID == "" && run.LeaseUntil.IsZero()) {
			return run
		}
		if domain.TerminalRunStatus(run.Status) || node != nil && node.Status == "failed" {
			t.Fatalf("dedicated SQL Worker settled before %s/%s: run=%s node=%+v", status, nodeStatus, run.Status, node)
		}
		for _, ancestorID := range ancestorIDs {
			ancestor, _ := store.RunState(ancestorID)
			if domain.TerminalRunStatus(ancestor.Status) {
				t.Fatal("ancestor settled before the required child state")
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("dedicated SQL Worker did not reach %s/%s: run=%s node=%+v", status, nodeStatus, run.Status, node)
		case <-ticker.C:
		}
	}
}

func assertNoMySQLNativeFamilyWorkerInstance(t *testing.T, admin *sql.DB, instanceID string) {
	t.Helper()
	var count int
	if err := admin.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM engine_instances WHERE instance_id=?", instanceID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("dedicated Worker heartbeat remained after refusal or shutdown: count=%d err=%v", count, err)
	}
}

func testMySQLNativeFamilyLegacyRuntimeRejected(t *testing.T, target reverseCandidateFixture,
	receipt executionstorage.MongoMySQLReverseHandoffReceipt, authorizationSHA string,
) {
	t.Helper()
	const reader = "'reverse_e2e_reader'@'%'"
	const runtimeAccount = "'reverse_e2e_runtime'@'%'"
	const archive = executionstorage.MongoMySQLNativeFamilyAttemptsTable
	target.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+runtimeAccount+" ACCOUNT UNLOCK")
	target.exec(t, "RENAME TABLE "+archive+" TO fixture_hidden_native_family_attempts")
	defer func() {
		target.exec(t, "RENAME TABLE fixture_hidden_native_family_attempts TO "+archive)
		target.exec(t, "ALTER USER "+runtimeAccount+" ACCOUNT LOCK")
		target.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	}()
	runtimeDB := openReverseCandidateFixture(t, target.runtimeDSN)
	defer runtimeDB.Close()
	startup := executionstorage.MySQLReverseRuntimeIntent{CandidateIdentitySHA256: receipt.CandidateIdentitySHA256,
		AuthorizationSHA256: authorizationSHA, ProcessRole: "worker"}
	err := executionstorage.CheckMySQLReverseRuntimeStartup(t.Context(), runtimeDB, &startup)
	if err == nil || !strings.Contains(err.Error(), "native family MySQL candidate is fenced") {
		t.Fatalf("the legacy Worker path accepted the v6 receipt without its family marker: %v", err)
	}
}

func testMySQLNativeFamilyChildLifecycle(t *testing.T, dsn string, target reverseCandidateFixture, receipt repo.MySQLMongoNativeFamilyReadback) {
	ctx := t.Context()
	target.exec(t, executionstorage.MongoMySQLLiveFamilyAttemptsDDL)
	if s, err := repo.OpenMySQLExecutionForStartup(ctx, dsn, nil); err == nil {
		s.Close()
		t.Fatal("ordinary SQL startup accepted the family publication candidate")
	} else if !strings.Contains(err.Error(), "native family MySQL candidate is fenced") {
		t.Fatalf("unexpected SQL startup fence: %v", err)
	}
	const archive = executionstorage.MongoMySQLNativeFamilyAttemptsTable
	target.exec(t, "RENAME TABLE "+archive+" TO fixture_retained_native_family_attempts, "+
		mongoReverseCandidateFixtureJournal+" TO fixture_retained_live_family_stage")
	fenced := executionstorage.CheckMySQLReverseRuntimeStartup(ctx, target.admin, nil)
	target.exec(t, "RENAME TABLE fixture_retained_native_family_attempts TO "+archive+
		", fixture_retained_live_family_stage TO "+mongoReverseCandidateFixtureJournal)
	if fenced == nil || !strings.Contains(fenced.Error(), "native family MySQL candidate is fenced") {
		t.Fatalf("SQL startup ignored the child publication marker on its own: %v", fenced)
	}
	store, err := repo.OpenMySQLExecution(ctx, dsn)
	if err != nil {
		t.Fatal("open authenticated fixture maintenance store")
	}
	defer store.Close()
	children, err := repo.NewMySQLNativeFamilyChildLifecycle(store, receipt)
	if err != nil {
		t.Fatal(err)
	}
	const rootID, nodeID, owner, runnerID = "sql-native-family-root", "first", "sql-family-fixture-worker", "sql-family-fixture-runner"
	if err := store.RegisterRunner(domain.Runner{ID: runnerID, Status: domain.RunnerStatusOnline, SessionTokenHash: strings.Repeat("c", 64)}, false); err != nil {
		t.Fatalf("could not register an isolated SQL Runner: %v", err)
	}
	rootWorkflow, found, err := store.WorkflowContext(ctx, "mysql-family-root-workflow")
	if err != nil || !found {
		t.Fatal("could not read the restored root workflow")
	}
	childWorkflow, found, err := store.WorkflowContext(ctx, "mysql-family-child-workflow")
	if err != nil || !found || len(childWorkflow.Nodes) != 1 {
		t.Fatal("could not read the restored child workflow")
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	root := domain.Run{
		ID: rootID, WorkflowID: rootWorkflow.ID, WorkflowSnapshot: rootWorkflow, Status: "running", CreatedAt: now,
		OwnerInstanceID: owner, Generation: 1, LeaseUntil: now.Add(2 * time.Minute),
		ExecutionContext: domain.TelemetryContext{ProjectID: receipt.ProjectID, ResponsibleUserID: myMongoFixtureUser, RunID: rootID,
			TraceID: rootID, ExecutionPinned: true, ExecutionMode: domain.ExecutionModeRunner, ExecutionRunnerID: runnerID,
			RunnerWorkspaceLayout: domain.RunnerWorkspaceLayoutShared},
		Nodes:  map[string]*domain.NodeRun{nodeID: {NodeID: nodeID, Status: "running", Attempt: 1, StartedAt: now}},
		Events: []domain.RunEvent{{ID: "sql-family-root-start", RunID: rootID, Type: "run.started", Timestamp: now}},
	}
	if _, created, err := store.CreateDispatchedRunContext(ctx, root, runstore.Dispatch{ProjectID: receipt.ProjectID,
		DispatchKey: "sql-family-fixture-root-key", Fingerprint: strings.Repeat("c", 64)}); err != nil || !created {
		t.Fatalf("could not dispatch the SQL continuation root: %v", err)
	}
	node := childWorkflow.Nodes[0].ID
	proposed := domain.Run{WorkflowID: childWorkflow.ID, WorkflowSnapshot: childWorkflow, Status: "running",
		ExecutionContext: root.ExecutionContext, Nodes: map[string]*domain.NodeRun{node: {NodeID: node, Status: "pending"}}}
	proposed.ExecutionContext.ParentRunID, proposed.ExecutionContext.ParentNodeID, proposed.ExecutionContext.WorkspaceRunID = rootID, nodeID, rootID
	foreign := proposed
	foreign.ExecutionContext.ProjectID = "unrelated-sql-project"
	if _, _, err := children.CreateOrAttachChildRun(ctx, foreign, owner, 1, 1); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("SQL child publication accepted a foreign project: %v", err)
	}
	foreign = proposed
	foreign.ExecutionContext.WorkspaceRunID = myMongoFamilyRoot
	if _, _, err := children.CreateOrAttachChildRun(ctx, foreign, owner, 1, 1); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("SQL child publication accepted a different workspace owner: %v", err)
	}
	wrong := receipt
	wrong.VerifiedStageSHA256 = strings.Repeat("0", 64)
	mismatched, err := repo.NewMySQLNativeFamilyChildLifecycle(store, wrong)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := mismatched.CreateOrAttachChildRun(ctx, proposed, owner, 1, 1); err == nil ||
		!strings.Contains(err.Error(), "differs from its independently verified stage") {
		t.Fatalf("SQL child publication accepted a different stage receipt: %v", err)
	}
	older, created, err := children.CreateOrAttachChildRun(ctx, proposed, owner, 1, 1)
	if err != nil || !created || older.ID != runstore.NativeRunnerChildRunID(rootID, nodeID, 1) ||
		older.ExecutionContext.WorkspaceRunID != rootID || older.OwnerInstanceID != "" || older.Generation != 0 {
		t.Fatalf("could not publish the exact unowned SQL child: %v", err)
	}
	if retry, created, err := children.CreateOrAttachChildRun(ctx, proposed, owner, 1, 1); err != nil || created || retry.ID != older.ID {
		t.Fatalf("SQL publication replay did not return the exact canonical child: %v", err)
	}
	if err := children.TryAcquireRunLease(older.ID, owner, 0, time.Minute); err != nil {
		t.Fatalf("could not acquire the newly published SQL child lease: %v", err)
	}
	older, err = store.RunWithNodes(older.ID)
	if err != nil || older.Nodes[node] == nil {
		t.Fatalf("normal SQL read lost the published child projection: %v", err)
	}
	older.Status = "succeeded"
	older.Nodes[node].Status, older.Nodes[node].Attempt = "succeeded", 1
	if err := children.PutRunAtRevision(older, older.Revision); err != nil {
		t.Fatalf("normal SQL settlement failed for the published child: %v", err)
	}
	if err := children.ReleaseRunLease(older.ID, owner, older.Generation); err != nil {
		t.Fatalf("could not release the settled SQL child lease: %v", err)
	}
	setParentAttempt := func(attempt int, childID string) {
		t.Helper()
		parent, err := store.RunWithNodes(rootID)
		if err != nil || parent.Nodes[nodeID] == nil {
			t.Fatalf("normal SQL read lost the parent node: %v", err)
		}
		parent.Nodes[nodeID].Attempt, parent.Nodes[nodeID].ChildRunID = attempt, childID
		if err := store.PutRunAtRevision(parent, parent.Revision); err != nil {
			t.Fatalf("could not advance SQL publication fixture: %v", err)
		}
	}
	setParentAttempt(1, "")
	if _, _, err := children.CreateOrAttachChildRun(ctx, proposed, owner, 1, 1); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("SQL publication reused a reserved detached attempt: %v", err)
	}
	setParentAttempt(2, older.ID)
	if carried, err := children.ReadAttachedChildRun(ctx, rootID, nodeID, older.ID, owner, 1, 2); err != nil || carried.ID != older.ID ||
		carried.Status != "succeeded" {
		t.Fatalf("SQL recovery lost the still-current child from a prior attempt: %v", err)
	}
	if _, err := children.ReadAttachedChildRun(ctx, rootID, nodeID, older.ID, owner, 1, 1); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("SQL child attached under a stale parent attempt: %v", err)
	}
	if _, err := children.ReadAttachedChildRun(ctx, rootID, nodeID, older.ID, owner, 2, 2); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("SQL child attached under a stale parent generation: %v", err)
	}
	setParentAttempt(2, "")
	secondID := runstore.NativeRunnerChildRunID(rootID, nodeID, 2)
	beforeRollback, err := store.RunWithNodes(rootID)
	if err != nil {
		t.Fatalf("could not read the parent revision before the SQL rollback: %v", err)
	}
	// The parent event insert is the last write in publication. A real
	// database failure must roll back the receipt, child and parent pointer.
	target.exec(t, "ALTER TABLE run_events ADD CONSTRAINT fixture_reject_family_event CHECK (event_id <> 'sop-"+secondID+"')")
	var server *mysql.MySQLError
	if _, _, err := children.CreateOrAttachChildRun(ctx, proposed, owner, 1, 2); !errors.As(err, &server) || server.Number != 3819 {
		t.Fatalf("SQL publication did not hit the fixture's last-write failure: %v", err)
	}
	var pending int
	if err := target.admin.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM runs WHERE id=?)
		+ (SELECT COUNT(*) FROM run_nodes WHERE run_id=?)
		+ (SELECT COUNT(*) FROM `+executionstorage.MongoMySQLLiveFamilyAttemptsTable+` WHERE child_run_id=?)
		+ (SELECT COUNT(*) FROM run_nodes WHERE run_id=? AND node_id=? AND JSON_UNQUOTE(JSON_EXTRACT(payload,'$.childRunId'))=?)`,
		secondID, secondID, secondID, rootID, nodeID, secondID).Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("failed SQL publication left permanent child or parent evidence: %v", err)
	}
	if parent, err := store.RunWithNodes(rootID); err != nil || parent.Revision != beforeRollback.Revision {
		t.Fatalf("failed SQL publication changed the parent revision: %v", err)
	}
	target.exec(t, "ALTER TABLE run_events DROP CHECK fixture_reject_family_event")
	current, created, err := children.CreateOrAttachChildRun(ctx, proposed, owner, 1, 2)
	if err != nil || !created || current.ID != secondID {
		t.Fatalf("the same SQL child attempt could not retry after rollback: %v", err)
	}
	if _, err := children.ReadAttachedChildRun(ctx, rootID, nodeID, older.ID, owner, 1, 2); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("SQL child recovery accepted a historical child instead of the current pointer: %v", err)
	}
	if attached, err := children.ReadAttachedChildRun(ctx, rootID, nodeID, current.ID, owner, 1, 2); err != nil || attached.ID != current.ID {
		t.Fatalf("SQL child recovery lost the new current attachment: %v", err)
	}
	const nestedOwner = "sql-family-nested-fixture-worker"
	if err := children.TryAcquireRunLease(current.ID, nestedOwner, current.Generation, time.Minute); err != nil {
		t.Fatalf("could not acquire the nested SQL parent lease: %v", err)
	}
	current, err = store.RunWithNodes(current.ID)
	if err != nil || current.Nodes[node] == nil {
		t.Fatalf("could not read the nested SQL parent: %v", err)
	}
	current.Nodes[node].Status, current.Nodes[node].Attempt = "running", 1
	if err := children.PutRunAtRevision(current, current.Revision); err != nil {
		t.Fatalf("could not start the nested SQL parent node: %v", err)
	}
	leafWorkflow, found, err := store.WorkflowContext(ctx, childWorkflow.Nodes[0].SOPWorkflowID)
	if err != nil || !found || len(leafWorkflow.Nodes) != 1 {
		t.Fatalf("could not read the restored nested workflow: %v", err)
	}
	leafNode := leafWorkflow.Nodes[0].ID
	leaf := domain.Run{WorkflowID: leafWorkflow.ID, WorkflowSnapshot: leafWorkflow, Status: "running",
		ExecutionContext: current.ExecutionContext, Nodes: map[string]*domain.NodeRun{leafNode: {NodeID: leafNode, Status: "pending"}}}
	leaf.ExecutionContext.ParentRunID, leaf.ExecutionContext.ParentNodeID = current.ID, node
	wrongWorkspace := leaf
	wrongWorkspace.ExecutionContext.WorkspaceRunID = current.ID
	if _, _, err := children.CreateOrAttachChildRun(ctx, wrongWorkspace, nestedOwner, current.Generation, 1); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("grandchild publication accepted the parent as workspace owner: %v", err)
	}
	grandchild, created, err := children.CreateOrAttachChildRun(ctx, leaf, nestedOwner, current.Generation, 1)
	grandchildID := runstore.NativeRunnerChildRunID(current.ID, node, 1)
	if err != nil || !created || grandchild.ID != grandchildID || grandchild.ExecutionContext.WorkspaceRunID != rootID {
		t.Fatalf("nested SQL publication lost the root workspace or immediate parent: %v", err)
	}
	if err := children.TryAcquireRunLease(grandchild.ID, nestedOwner, grandchild.Generation, time.Minute); err != nil {
		t.Fatalf("could not acquire the attached grandchild's SQL lease: %v", err)
	}
	grandchild, err = store.RunWithNodes(grandchild.ID)
	if err != nil || grandchild.OwnerInstanceID != nestedOwner || grandchild.Generation <= 0 {
		t.Fatalf("could not independently read the attached SQL lease: %v", err)
	}
	if err := children.RenewRunLease(grandchild.ID, nestedOwner, grandchild.Generation, 2*time.Minute); err != nil {
		t.Fatalf("attached SQL child could not renew its own lease: %v", err)
	}
	beforeDetach, err := store.RunWithNodes(grandchild.ID)
	if err != nil || !beforeDetach.LeaseUntil.After(grandchild.LeaseUntil) {
		t.Fatalf("SQL lease renewal did not advance the deadline: %v", err)
	}
	beforeDetach.Nodes[leafNode].Status, beforeDetach.Nodes[leafNode].Attempt = "running", 1
	taskStart := domain.RunEvent{ID: "sql-attached-child-start", RunID: grandchild.ID, NodeID: leafNode, Type: "node.started", Timestamp: time.Now().UTC()}
	beforeDetach.Events = []domain.RunEvent{taskStart}
	if err := children.PutRun(beforeDetach); err != nil {
		t.Fatalf("could not persist work for the currently attached child: %v", err)
	}
	persisted, found := store.RunState(grandchild.ID)
	if !found || persisted.Revision != beforeDetach.Revision+1 || persisted.Nodes[leafNode].Status != "running" ||
		len(persisted.Events) != 1 || persisted.Events[0].ID != taskStart.ID {
		t.Fatal("ordinary SQL read did not return the committed child progress")
	}
	runnerTask := domain.RunnerTask{
		ID: "sql-attached-native-child-task", RunID: grandchild.ID, NodeID: leafNode,
		RunnerID: runnerID, Provider: "terminal", Command: "printf child",
		Workspace:           "runs/" + rootID + "/workspace",
		Invocation:          &domain.RunnerInvocation{RunID: grandchild.ID, NodeID: leafNode},
		ExecutionLeaseOwner: nestedOwner, ExecutionLeaseGeneration: grandchild.Generation, ExecutionNodeAttempt: 1,
	}
	badTask := runnerTask
	badTask.Workspace = "runs/" + current.ID + "/workspace"
	requireFamilyRunnerTaskConflict(t, children, badTask)
	badTask = runnerTask
	badTask.ExecutionNodeAttempt++
	requireFamilyRunnerTaskConflict(t, children, badTask)
	if _, found := store.RunnerTask(runnerTask.ID); found {
		t.Fatal("a rejected invocation entered the ordinary SQL Runner queue")
	}
	if err := children.PutRunnerTask(runnerTask); err != nil {
		t.Fatalf("could not queue work for the currently attached child: %v", err)
	}
	claimTime := time.Now().UTC()
	claim, found, err := children.ClaimRunnerTask(runnerID, []string{"terminal"}, claimTime, time.Minute, false)
	if err != nil || !found || claim.ID != runnerTask.ID || claim.RunID != grandchild.ID || claim.Invocation == nil ||
		claim.Invocation.NodeID != leafNode || claim.Workspace != runnerTask.Workspace || claim.Attempt != 1 ||
		claim.ExecutionLeaseOwner != "" || claim.ExecutionLeaseGeneration != 0 || claim.ExecutionNodeAttempt != 0 {
		t.Fatalf("SQL Runner claim did not receive the verified child invocation: %v", err)
	}
	if err := children.PutRunnerTask(runnerTask); err != nil {
		t.Fatalf("the attached Worker could not replay its existing queue record: %v", err)
	}
	badTask = runnerTask
	badTask.Command = "printf conflicting"
	requireFamilyRunnerTaskConflict(t, children, badTask)
	if err := store.CompleteRunnerTask(claim.ID, runnerID, claim.Attempt, domain.RunnerTaskSuccess, nil, "child", "", nil, nil, claimTime.Add(time.Second)); err != nil {
		t.Fatalf("the SQL Runner claim could not settle after the attached replay: %v", err)
	}
	queuedBeforeDetach := runnerTask
	queuedBeforeDetach.ID = "sql-task-queued-before-detach"
	if err := children.PutRunnerTask(queuedBeforeDetach); err != nil {
		t.Fatalf("could not stage a Runner invocation before removing the attachment: %v", err)
	}
	stale := persisted
	stale.Status = "succeeded"
	staleAttempt := *persisted.Nodes[leafNode]
	staleAttempt.Status = "succeeded"
	stale.Nodes = map[string]*domain.NodeRun{leafNode: &staleAttempt}
	stale.Events = append(slices.Clone(persisted.Events), domain.RunEvent{ID: "sql-detached-child-finish", RunID: grandchild.ID, Type: "run.succeeded", Timestamp: time.Now().UTC()})
	setParentAttempt(2, "")
	if _, found, err := children.ClaimRunnerTask(runnerID, []string{"terminal"}, claimTime, time.Minute, false); err != nil || found {
		t.Fatalf("the Runner could claim a task after its ancestor was detached: found=%t err=%v", found, err)
	}
	detachedTask := runnerTask
	detachedTask.ID = "sql-detached-native-child-task"
	requireFamilyRunnerTaskConflict(t, children, detachedTask)
	if err := children.PutRun(stale); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("worker committed a detached child outcome with its old lease: %v", err)
	}
	if _, err := children.ReadAttachedChildRun(ctx, current.ID, node, grandchildID, nestedOwner, current.Generation, 1); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("grandchild recovered after the ancestor attachment was detached: %v", err)
	}
	const replacement = "sql-family-replacement-fixture-worker"
	if err := children.RenewRunLease(grandchild.ID, nestedOwner, grandchild.Generation, 3*time.Minute); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("a detached grandchild renewed its SQL lease: %v", err)
	}
	if err := children.TryAcquireRunLease(grandchild.ID, replacement, grandchild.Generation, time.Minute); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("a detached grandchild granted a replacement SQL lease: %v", err)
	}
	if detached, found := store.RunState(grandchild.ID); !found || detached.Generation != grandchild.Generation ||
		detached.OwnerInstanceID != nestedOwner || !detached.LeaseUntil.Equal(beforeDetach.LeaseUntil) ||
		detached.Revision != persisted.Revision || detached.Status != "running" || len(detached.Events) != len(persisted.Events) ||
		detached.Nodes[leafNode].Status != "running" {
		t.Fatal("fenced writes changed the detached child, lease or event log")
	}
	if err := children.ReleaseRunLease(grandchild.ID, nestedOwner, grandchild.Generation); err != nil {
		t.Fatalf("the prior worker could not relinquish its detached child lease: %v", err)
	}
	setParentAttempt(3, current.ID)
	if attached, err := children.ReadAttachedChildRun(ctx, current.ID, node, grandchildID, nestedOwner, current.Generation, 1); err != nil || attached.ID != grandchildID {
		t.Fatalf("SQL recovery did not follow the retained ancestor across attempts: %v", err)
	}
	if err := children.TryAcquireRunLease(grandchild.ID, replacement, grandchild.Generation, time.Minute); err != nil {
		t.Fatalf("the replacement worker could not lease the reattached grandchild: %v", err)
	}
	recovered, found := store.RunState(grandchild.ID)
	if !found || recovered.OwnerInstanceID != replacement || recovered.Generation != grandchild.Generation+1 {
		t.Fatal("the reattached SQL lease did not advance its fencing generation")
	}
	if err := children.RenewRunLease(grandchild.ID, nestedOwner, grandchild.Generation, time.Minute); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("the previous SQL lease generation could still renew: %v", err)
	}
	if err := children.PutRun(stale); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("the previous generation could overwrite its replacement's snapshot: %v", err)
	}
	requireFamilyRunnerTaskConflict(t, children, detachedTask)
	if _, found := store.RunnerTask(detachedTask.ID); found {
		t.Fatal("a detached or replaced Worker left a claimable Runner task")
	}
	if task, found := store.RunnerTask(runnerTask.ID); !found || task.Status != domain.RunnerTaskSuccess ||
		task.Result != "child" || task.Command != runnerTask.Command || task.Attempt != 1 {
		t.Fatal("rejected enqueues or replays altered the original SQL Runner result")
	}
	if _, found, err := children.ClaimRunnerTask(runnerID, []string{"terminal"}, claimTime, time.Minute, false); err != nil || found {
		t.Fatalf("the replacement Worker silently reauthorized stale queued work: found=%t err=%v", found, err)
	}
	replacementTask := queuedBeforeDetach
	replacementTask.ExecutionLeaseOwner, replacementTask.ExecutionLeaseGeneration = replacement, recovered.Generation
	requireFamilyRunnerTaskConflict(t, children, replacementTask)
	replacementTask.ID = "sql-task-queued-by-replacement"
	replacementTask.CreatedAt = claimTime.Add(time.Second)
	if err := children.PutRunnerTask(replacementTask); err != nil {
		t.Fatalf("could not enqueue work under the replacement lease: %v", err)
	}
	claim, found, err = children.ClaimRunnerTask(runnerID, []string{"terminal"}, claimTime, time.Minute, false)
	if err != nil || !found || claim.ID != replacementTask.ID || claim.Attempt != 1 {
		t.Fatalf("the stale queue head blocked the replacement invocation: found=%t err=%v", found, err)
	}
	if err := store.CompleteRunnerTask(claim.ID, runnerID, claim.Attempt, domain.RunnerTaskSuccess, nil, "replacement", "", nil, nil, claimTime.Add(time.Second)); err != nil {
		t.Fatalf("could not settle the replacement Runner invocation: %v", err)
	}
	if task, found := store.RunnerTask(queuedBeforeDetach.ID); !found || task.Status != domain.RunnerTaskQueued || task.Attempt != 0 ||
		task.ExecutionLeaseGeneration != grandchild.Generation {
		t.Fatal("the old queue entry acquired a Runner lease or changed its recorded Worker fence")
	}
	if err := children.PutRunAtRevision(recovered, recovered.Revision-1); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("the current worker could persist a stale graph revision: %v", err)
	}
	wrongChild := recovered
	forgedNode := *recovered.Nodes[leafNode]
	forgedNode.ChildRunID = "unpublished-fake-sql-child"
	wrongChild.Nodes = map[string]*domain.NodeRun{leafNode: &forgedNode}
	if err := children.PutRun(wrongChild); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("a snapshot update bypassed canonical child publication: %v", err)
	}
	recovered.Status, recovered.Nodes[leafNode].Status = "succeeded", "succeeded"
	recovered.Events = append(recovered.Events, domain.RunEvent{ID: "sql-recovered-child-finish", RunID: grandchild.ID, Type: "run.succeeded", Timestamp: time.Now().UTC()})
	if err := children.PutRunAtRevision(recovered, recovered.Revision); err != nil {
		t.Fatalf("the replacement worker could not settle the reattached child: %v", err)
	}
	if settled, found := store.RunState(grandchild.ID); !found || settled.Status != "succeeded" || settled.Nodes[leafNode].Status != "succeeded" ||
		settled.Revision != recovered.Revision+1 || len(settled.Events) != 2 || settled.Events[1].ID != "sql-recovered-child-finish" {
		t.Fatal("SQL settlement did not preserve exactly the new outcome and event")
	}
	t.Log("mongo_native_family_sql_child_write=detached_and_stale_writes_refused_before_replacement_settlement")
	t.Log("mongo_native_family_sql_runner_enqueue=detached_and_stale_tasks_refused")
	t.Log("mongo_native_family_sql_runner_claim=detached_and_stale_queue_tasks_unclaimed")
	t.Log("mongo_native_family_sql_child_lease=detached_lease_refused_and_generation_advanced")
	var grandchildRows int
	if err := target.admin.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+executionstorage.MongoMySQLLiveFamilyAttemptsTable+` a
		JOIN runs c ON c.id=a.child_run_id AND c.quota_parent_run_id=a.parent_run_id AND c.quota_project_id=a.project_id
		WHERE a.child_run_id=? AND a.parent_run_id=? AND a.parent_node_id=? AND a.workspace_run_id=?
		AND a.verified_stage_sha256=? AND a.run_readback_sha256=?
		AND JSON_UNQUOTE(JSON_EXTRACT(c.execution_context,'$.workspaceRunId'))=?
		AND NOT EXISTS(SELECT 1 FROM run_dispatch_keys d WHERE d.run_id=c.id)`,
		grandchildID, current.ID, node, rootID, receipt.VerifiedStageSHA256, receipt.RunReadbackSHA256, rootID).Scan(&grandchildRows); err != nil || grandchildRows != 1 {
		t.Fatalf("SQL grandchild has no independent matching publication receipt: %v", err)
	}
	t.Log("mongo_native_family_sql_grandchild=published_with_root_workspace_and_ancestor_fence")

	var currentRows, historicalRows, archiveRows int
	if err := target.admin.QueryRowContext(ctx, `SELECT
		COALESCE(SUM(a.attempt=2 AND a.child_run_id=?),0), COALESCE(SUM(a.attempt=1 AND a.child_run_id=?),0),
		(SELECT COUNT(*) FROM `+executionstorage.MongoMySQLNativeFamilyAttemptsTable+`)
		FROM `+executionstorage.MongoMySQLLiveFamilyAttemptsTable+` a
		JOIN runs c ON c.id=a.child_run_id AND c.quota_parent_run_id=a.parent_run_id AND c.quota_project_id=a.project_id
		WHERE a.parent_run_id=? AND a.parent_node_id=? AND a.project_id=?
		AND JSON_UNQUOTE(JSON_EXTRACT(c.execution_context,'$.workspaceRunId'))=a.workspace_run_id AND a.workspace_run_id=a.parent_run_id
		AND a.verified_stage_sha256=? AND a.run_readback_sha256=?
		AND NOT EXISTS(SELECT 1 FROM run_dispatch_keys d WHERE d.run_id=c.id)`,
		current.ID, older.ID, rootID, nodeID, receipt.ProjectID, receipt.VerifiedStageSHA256,
		receipt.RunReadbackSHA256).Scan(&currentRows, &historicalRows, &archiveRows); err != nil ||
		currentRows != 1 || historicalRows != 1 || archiveRows != 2 {
		t.Fatalf("SQL publication changed native child identity or archived evidence: %v", err)
	}
	t.Log("mongo_native_family_sql_child_lifecycle=published_reattached_and_rolled_back")
	testMySQLNativeFamilyWorkerRestart(t, store, receipt)
}

const (
	mysqlFamilySandbox  = "sql-family-worker-native"
	mysqlFamilyRoot     = "sql-family-worker-root"
	mysqlFamilyMiddle   = "sql-family-worker-middle"
	mysqlFamilyLeaf     = "sql-family-worker-leaf"
	mysqlFamilyDelegate = "delegate"
	mysqlFamilyGate     = "review"
	mysqlFamilyPrepare  = "prepare"
	mysqlFamilyCheck    = "check"
	mysqlFamilyFinalize = "finalize"
	mysqlFamilyWitness  = "mysql-native-family-shared-runner-workspace"
)

func publishMySQLNativeFamilyFixtureWorkflows(t *testing.T, store *repo.Store, project string, rootApproval bool) {
	t.Helper()
	if err := store.PutSandbox(domain.SandboxProfile{ID: mysqlFamilySandbox, Name: mysqlFamilySandbox, ProjectID: project,
		Driver: domain.SandboxDriverNative}); err != nil {
		t.Fatal(err)
	}
	gate := domain.WorkflowNode{ID: mysqlFamilyGate, Name: "Approval", Type: "approval"}
	leaf := domain.WorkflowDefinition{ID: mysqlFamilyLeaf, Nodes: []domain.WorkflowNode{
		{ID: mysqlFamilyCheck, Name: "Read shared workspace", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1,
			Script: "set -eu\ntest \"$(cat runner-witness.txt)\" = '" + mysqlFamilyWitness + "'\ncat runner-witness.txt"},
	}}
	middle := domain.WorkflowDefinition{ID: mysqlFamilyMiddle, Nodes: []domain.WorkflowNode{
		{ID: mysqlFamilyDelegate, Name: "Delegate", Type: "sop", SOPWorkflowID: mysqlFamilyLeaf},
	}}
	root := domain.WorkflowDefinition{ID: mysqlFamilyRoot, Nodes: []domain.WorkflowNode{
		{ID: mysqlFamilyPrepare, Name: "Prepare shared workspace", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1,
			Script: "printf '%s' '" + mysqlFamilyWitness + "' > runner-witness.txt"},
		{ID: mysqlFamilyDelegate, Name: "Delegate", Type: "sop", SOPWorkflowID: mysqlFamilyMiddle},
	}, Edges: []domain.WorkflowEdge{{ID: "prepare-delegate", Source: mysqlFamilyPrepare, Target: mysqlFamilyDelegate, When: "success"}}}
	leaf.Nodes = append(leaf.Nodes, gate)
	leaf.Edges = []domain.WorkflowEdge{{ID: "check-gate", Source: mysqlFamilyCheck, Target: mysqlFamilyGate, When: "success"}}
	if rootApproval {
		root.Nodes = append(root.Nodes, gate, domain.WorkflowNode{ID: mysqlFamilyFinalize, Name: "Finish after approval",
			Type: "script", ScriptLanguage: "shell", MaxAttempts: 1, Script: "cat runner-witness.txt"})
		root.Edges = append(root.Edges,
			domain.WorkflowEdge{ID: "delegate-review", Source: mysqlFamilyDelegate, Target: mysqlFamilyGate, When: "success"},
			domain.WorkflowEdge{ID: "review-finalize", Source: mysqlFamilyGate, Target: mysqlFamilyFinalize, When: "success"})
	}
	for _, flow := range []domain.WorkflowDefinition{leaf, middle, root} {
		flow.Name, flow.ProjectID, flow.SandboxProfileID = flow.ID, project, mysqlFamilySandbox
		if _, err := store.SaveWorkflow(flow); err != nil {
			t.Fatalf("save SQL Worker fixture workflow %s: %v", flow.ID, err)
		}
		if _, err := store.PublishWorkflow(flow.ID); err != nil {
			t.Fatalf("publish SQL Worker fixture workflow %s: %v", flow.ID, err)
		}
	}
}

func testMySQLNativeFamilyWorkerRestart(t *testing.T, store *repo.Store, receipt repo.MySQLMongoNativeFamilyReadback) {
	t.Helper()
	ctx := t.Context()
	const note = "SQL child approved following Worker restart"
	publishMySQLNativeFamilyFixtureWorkflows(t, store, receipt.ProjectID, false)
	workspace := runtime.NewManager(t.TempDir())
	newWorker := func(id string) *engine.Engine {
		t.Helper()
		lifecycle, err := repo.NewMySQLNativeFamilyWorkerLifecycle(store, receipt)
		if err != nil {
			t.Fatal(err)
		}
		worker := engine.NewWithExecutionRuntime(store, workspace, store.CatalogRepo, store.CatalogRepo,
			engine.ExecutionConfiguration{Runners: lifecycle.RunnerBackend()}, engine.ExecutionRuntimeStores{Lifecycle: lifecycle})
		worker.ConfigureExecution(id, "sql-family-worker-host", 25*time.Second, true)
		t.Cleanup(func() { drainMySQLNativeFamilyWorker(t, worker) })
		return worker
	}
	first := newWorker("sql-family-engine-first")
	runnerID, _, stopRunner := startMySQLNativeFamilyRunner(t, store, first, receipt.ProjectID)
	defer stopRunner()
	scope := domain.TelemetryContext{ProjectID: receipt.ProjectID, ResponsibleUserID: myMongoFixtureUser,
		ExecutionPinned: true, ExecutionMode: domain.ExecutionModeRunner, ExecutionRunnerID: runnerID,
		RunnerWorkspaceLayout: domain.RunnerWorkspaceLayoutShared}
	dispatch := runstore.Dispatch{ProjectID: receipt.ProjectID, DispatchKey: "sql-family-real-worker-dispatch", Fingerprint: strings.Repeat("f", 64)}
	root, err := first.StartDispatchedRun(ctx, mysqlFamilyRoot, "fixture", nil, scope, dispatch)
	if err != nil {
		t.Fatalf("dispatch real SQL Worker fixture: %v", err)
	}
	childID := runstore.NativeRunnerChildRunID(root.ID, mysqlFamilyDelegate, 1)
	leafID := runstore.NativeRunnerChildRunID(childID, mysqlFamilyDelegate, 1)
	await := func(runID, status, nodeID, nodeStatus string) domain.Run {
		t.Helper()
		deadline, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			run, _ := store.RunState(runID)
			node := run.Nodes[nodeID]
			if run.Status == status && node != nil && node.Status == nodeStatus {
				return run
			}
			if node != nil && node.Status == "failed" {
				t.Fatalf("SQL Worker node %s failed: %s", nodeID, node.Error)
			}
			select {
			case <-deadline.Done():
				parent, _ := store.RunState(root.ID)
				child, _ := store.RunState(childID)
				t.Fatalf("SQL Worker did not reach %s/%s: root=%s %+v, child=%s %+v, observed=%s %+v",
					status, nodeStatus, parent.Status, parent.Nodes[mysqlFamilyDelegate], child.Status, child.Nodes[mysqlFamilyDelegate], run.Status, node)
			case <-ticker.C:
			}
		}
	}
	before := await(leafID, "waiting", mysqlFamilyGate, "waiting_approval")
	drainMySQLNativeFamilyWorker(t, first)
	second := newWorker("sql-family-engine-replacement")
	if err := second.ApproveAs(leafID, mysqlFamilyGate, note, myMongoFixtureUser, "fixture-approver"); err != nil {
		t.Fatalf("approve the original leaf on the replacement SQL Worker: %v", err)
	}
	second.ResumeInterruptedRuns()
	finished := await(root.ID, "succeeded", mysqlFamilyDelegate, "succeeded")
	leaf, err := store.RunWithNodes(leafID)
	if err != nil || leaf.Nodes[mysqlFamilyGate] == nil || leaf.Generation <= before.Generation || leaf.Nodes[mysqlFamilyGate].Approval == nil ||
		leaf.Nodes[mysqlFamilyGate].Approval.UserID != myMongoFixtureUser || leaf.ExecutionContext.WorkspaceRunID != root.ID {
		t.Fatalf("replacement Worker did not preserve the original approval and workspace: %v", err)
	}
	child, err := store.RunWithNodes(childID)
	if err != nil || child.Nodes[mysqlFamilyDelegate] == nil || child.Nodes[mysqlFamilyDelegate].ChildRunID != leafID ||
		finished.Nodes[mysqlFamilyDelegate].ChildRunID != childID {
		t.Fatalf("SQL Worker restart did not retain the original nested attachments: %v", err)
	}
	decision := slices.IndexFunc(finished.Artifacts, func(a domain.Artifact) bool { return a.Name == "decision" })
	if decision < 0 {
		t.Fatal("nested approval did not reach the original root artifact list")
	}
	_, body, err := store.OpenArtifactContent(ctx, root.ID, finished.Artifacts[decision].ID)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	if err != nil || !strings.Contains(string(data), note) {
		t.Fatalf("SQL Worker did not persist the original approval artifact: %v", err)
	}
	rootTask, leafTask := false, false
	for _, task := range store.RunnerTasks() {
		if task.RunnerID != runnerID || task.Provider != "terminal" || task.Status != domain.RunnerTaskSuccess || task.Attempt != 1 {
			continue
		}
		if task.RunID == root.ID && task.NodeID == mysqlFamilyPrepare && task.ExecutionLeaseOwner == "" {
			rootTask = true
		}
		if task.RunID == leafID && task.NodeID == mysqlFamilyCheck && strings.Contains(task.Result, mysqlFamilyWitness) &&
			task.ExecutionLeaseOwner == "sql-family-engine-first" && task.ExecutionLeaseGeneration > 0 &&
			task.ExecutionNodeAttempt == 1 && task.Workspace == "runs/"+root.ID+"/workspace" {
			leafTask = true
		}
	}
	if !rootTask || !leafTask {
		t.Fatal("independent SQL read did not find the actual Runner results for the root and fenced leaf")
	}
	t.Log("mongo_native_family_sql_runner_daemon=shared_workspace_executed")
	t.Log("mongo_native_family_sql_worker_restart=original_nested_approval_settled")
}

func startMySQLNativeFamilyRunner(t *testing.T, store *repo.Store, worker *engine.Engine, projectID string) (string, string, func()) {
	t.Helper()
	var random [32]byte
	if _, err := rand.Read(random[:]); err != nil {
		t.Fatal(err)
	}
	bootstrap := hex.EncodeToString(random[:])
	t.Setenv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN", bootstrap)
	ctx, stop := context.WithCancel(t.Context())
	router, background := httpapi.NewWithNotificationsAndBackground(ctx, store, worker, nil, "", "", notification.New(store),
		httpapi.BackgroundOptions{ExecutionProjectID: projectID})
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	t.Cleanup(background.Stop)
	id, stopRunner := startMySQLNativeFamilyRunnerDaemon(t, ctx, store, server.URL, bootstrap)
	return id, server.URL, sync.OnceFunc(func() {
		stopRunner()
		stop()
		server.Close()
		background.Stop()
	})
}

func startMySQLNativeFamilyRunnerDaemon(t *testing.T, parent context.Context, store *repo.Store, url, bootstrap string) (string, func()) {
	t.Helper()
	if !runtime.NativeSandboxAvailable(domain.SandboxDriverNative) {
		t.Fatal("SQL native family Runner fixture requires the native sandbox")
	}
	ctx, stop := context.WithCancel(parent)
	state := filepath.Join(t.TempDir(), "runner-state.json")
	daemon, err := executionrunner.New(executionrunner.Config{
		ServerURL: url, BootstrapToken: bootstrap, Name: "sql-native-family-terminal",
		StatePath: state, DefaultWorkspaceRoot: t.TempDir(), DisableAutoUpdate: true,
		HeartbeatInterval: time.Second, LongPollTimeout: 2 * time.Second,
	})
	if err != nil {
		stop()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- daemon.Run(ctx) }()
	cleanup := sync.OnceFunc(func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("SQL Runner daemon exited: %v", err)
			}
		case <-time.After(8 * time.Second):
			t.Error("SQL Runner daemon did not stop")
		}
	})
	t.Cleanup(cleanup)
	deadline := time.NewTimer(20 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		var registration struct {
			RunnerID string `json:"runnerId"`
		}
		if raw, err := os.ReadFile(state); err == nil && json.Unmarshal(raw, &registration) == nil {
			if runner, ok := store.Runner(registration.RunnerID); ok && runner.Status == domain.RunnerStatusOnline &&
				runner.SupportsProvider("terminal") && runner.SupportsNativeSandbox(domain.SandboxDriverNative) {
				return runner.ID, cleanup
			}
		}
		select {
		case <-deadline.C:
			t.Fatal("SQL Runner daemon did not report its terminal and native sandbox capabilities")
		case <-ticker.C:
		}
	}
}

func drainMySQLNativeFamilyWorker(t *testing.T, worker *engine.Engine) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if err := worker.Drain(ctx); err != nil {
		t.Errorf("drain SQL fixture Worker: %v", err)
	}
}

func requireFamilyRunnerTaskConflict(t *testing.T, lifecycle *repo.MySQLNativeFamilyChildLifecycle, task domain.RunnerTask) {
	t.Helper()
	if err := lifecycle.PutRunnerTask(task); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("invalid or stale native child invocation was accepted: %v", err)
	}
}

func verifyMySQLMongoNativeFamilySQL(t *testing.T, admin, reader *sql.DB, intent executionstorage.MongoMySQLReverseCandidateIntent, nativeIDs []string, stageSHA string) {
	ctx := t.Context()
	var children, current, older int
	var rootID string
	const evidence = executionstorage.MongoMySQLNativeFamilyAttemptsTable
	err := reader.QueryRowContext(ctx, `SELECT COUNT(*), MIN(e.parent_run_id),
		COALESCE(SUM(e.current_attachment AND e.attempt=2 AND e.parent_attempt=3 AND JSON_UNQUOTE(JSON_EXTRACT(n.payload,'$.childRunId'))=c.id), 0),
		COALESCE(SUM(NOT e.current_attachment AND e.attempt=1 AND e.parent_attempt=3 AND JSON_UNQUOTE(JSON_EXTRACT(n.payload,'$.childRunId'))<>c.id), 0)
		FROM `+evidence+` e
		JOIN runs c ON c.id=e.child_run_id AND c.quota_parent_run_id=e.parent_run_id AND c.quota_project_id=e.project_id
		JOIN runs p ON p.id=e.parent_run_id AND p.status='succeeded' AND p.workspace_cleaned_at IS NOT NULL
		JOIN run_nodes n ON n.run_id=p.id AND n.node_id=e.parent_node_id AND n.attempt=e.parent_attempt
		WHERE c.status='succeeded' AND c.lease_until IS NULL AND c.owner_instance_id='' AND c.workflow_id=e.workflow_id
		AND JSON_UNQUOTE(JSON_EXTRACT(c.execution_context,'$.parentRunId'))=p.id
		AND JSON_UNQUOTE(JSON_EXTRACT(c.execution_context,'$.parentNodeId'))=n.node_id
		AND JSON_UNQUOTE(JSON_EXTRACT(c.execution_context,'$.workspaceRunId'))=e.workspace_run_id AND e.workspace_run_id=p.id
		AND NOT EXISTS (SELECT 1 FROM run_dispatch_keys d WHERE d.run_id=c.id)`).Scan(&children, &rootID, &current, &older)
	if err != nil || children != 2 || current != 1 || older != 1 || !slices.Contains(nativeIDs, rootID) {
		t.Fatalf("SQL readback changed current or historical child identity, parent attempt, dispatch or workspace: %v", err)
	}
	var key string
	if err := reader.QueryRowContext(ctx, `SELECT dispatch_key FROM run_dispatch_keys WHERE run_id=?`, rootID).Scan(&key); err != nil || key != "family-native-dispatch" {
		t.Fatal("SQL return lost the native root's exact original dispatch")
	}
	if _, err := executionstorage.DecideMongoMySQLReverseHandoff(ctx, reader, executionstorage.MongoMySQLReverseHandoffIntent{Stage: intent}, true, nil); err == nil || !strings.Contains(err.Error(), "no MySQL runtime write authority") {
		t.Fatalf("a native family stage acquired reverse runtime authority without a production handoff: %v", err)
	}
	if err := executionstorage.CheckMySQLReverseRuntimeStartup(ctx, reader, nil); err == nil || !strings.Contains(err.Error(), "fenced for offline staging") {
		t.Fatalf("ordinary SQL startup accepted the isolated v6 readback candidate: %v", err)
	}
	mysqlExecFixture(t, admin, "RENAME TABLE "+mongoReverseCandidateFixtureJournal+" TO fixture_retained_mongo_reverse_stage")
	startupErr := executionstorage.CheckMySQLReverseRuntimeStartup(ctx, reader, nil)
	configuredStartupErr := executionstorage.CheckMySQLReverseRuntimeStartup(ctx, reader, &executionstorage.MySQLReverseRuntimeIntent{
		CandidateIdentitySHA256: strings.Repeat("a", 64), AuthorizationSHA256: stageSHA, ProcessRole: "worker",
	})
	mysqlExecFixture(t, admin, "RENAME TABLE fixture_retained_mongo_reverse_stage TO "+mongoReverseCandidateFixtureJournal)
	for _, err := range []error{startupErr, configuredStartupErr} {
		if err == nil || !strings.Contains(err.Error(), "native family MySQL candidate is fenced for offline staging") {
			t.Fatalf("SQL startup ignored the durable v6 attempt marker with the stage journal absent: %v", err)
		}
	}
	mysqlExecFixture(t, admin, "UPDATE "+evidence+" SET parent_attempt=2 WHERE current_attachment=1")
	if checked, err := executionstorage.VerifyMongoMySQLReverseCandidate(ctx, reader, intent); err == nil || checked.Kind != "" ||
		!strings.Contains(err.Error(), "content differs from the exact typed MongoDB manifest") {
		t.Fatalf("SQL verification accepted modified parent attempt evidence: %v", err)
	}
	if checked, err := repo.VerifyMySQLMongoNativeFamilyReadback(ctx, reader, intent, stageSHA); err == nil || checked.Kind != "" ||
		!strings.Contains(err.Error(), "content differs from the exact typed MongoDB manifest") {
		t.Fatalf("ordinary MySQL family readback accepted modified parent attempt evidence: %v", err)
	}
	mysqlExecFixture(t, admin, "UPDATE "+evidence+" SET parent_attempt=3 WHERE current_attachment=1")
}
