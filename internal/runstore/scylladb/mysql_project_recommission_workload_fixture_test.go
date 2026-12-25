// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	workloadFixtureEnv         = "MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_"
	workloadFixtureProject     = "mysql-scylla-original-project"
	workloadFixtureRunner      = "fixture-scylla-handoff-runner"
	workloadFixtureOwner       = int64(9007199254740881)
	workloadFixtureAuditor     = "fixture_scylla_return_auditor"
	workloadFixtureWorker      = "fixture_scylla_recommission_worker"
	workloadFixtureScript      = "printf 'recommission-ok'"
	workloadFixtureFlow        = "fixture-scylla-recommission-flow"
	workloadFixtureDispatchKey = "fixture-recommission-native-01"
)

func workloadFixtureInputs(t *testing.T, phase string) (MySQLScyllaCandidate, string, runstore.Dispatch, string) {
	t.Helper()
	get := func(name string) string { return os.Getenv(workloadFixtureEnv + name) }
	if get("RECOMMISSION_WORKLOAD") != phase {
		t.Skip("requires the disposable loopback native Issue recommission fixture")
	}
	port, err := strconv.Atoi(get("PORT"))
	decision := get("RECOMMISSION_DECISION_SHA256")
	if err != nil || port < 1 || port > 65535 || get("HOST") != "127.0.0.1" || get("DATACENTER") != "datacenter1" ||
		get("SERVER_NAME") != "localhost" || !filepath.IsAbs(get("CA_FILE")) || get("KEYSPACE") != "mantis_test_mysql_scylla_stage" ||
		!validMySQLHistorySHA256(decision) {
		t.Fatal("requires the exact isolated TLS fixture and verified v28 decision")
	}
	candidate := MySQLScyllaCandidate{Stager: "fixture_stage", Reader: "fixture_verify", Administrator: ConnectionConfig{
		Hosts: []string{get("HOST")}, Port: port, DataCenter: get("DATACENTER"), ServerName: get("SERVER_NAME"),
		CAFile: get("CA_FILE"), Keyspace: get("KEYSPACE"), Username: "cassandra",
	}}
	dispatch := runstore.Dispatch{ProjectID: workloadFixtureProject, DispatchKey: workloadFixtureDispatchKey, Fingerprint: strings.Repeat("f", 64)}
	id, err := RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey)
	if err != nil {
		t.Fatal(err)
	}
	return candidate, decision, dispatch, id
}

func requireWorkloadFixtureAuthority(t *testing.T, ctx context.Context, target *mySQLScyllaTarget, digest string, active bool) {
	t.Helper()
	catalog, err := target.loadProjectRecommissionCatalog(ctx, false)
	if err != nil {
		t.Fatalf("could not audit the v28 workload catalog: %v", err)
	}
	raw, err := target.readRecommissionRecord(ctx)
	if err != nil || target.checkRecommissionJournal(ctx, raw, false) != nil {
		t.Fatal("could not verify the unique workload decision")
	}
	decision, err := decodeScyllaRecommissionStartupDecision(raw, workloadFixtureAuditor, digest)
	restore := decision.Plan.Restore
	if err != nil || decision.Catalog != catalog.recommissionReceipt(decision.Catalog.PlanSHA256) ||
		decision.Plan.NextWorkerRole != workloadFixtureWorker || decision.Plan.RetiredWorkerRole != "fixture_scylla_handoff_worker" ||
		decision.DecisionRole != "fixture_scylla_recommission_decision" || restore.Binding.Source.ProjectID != workloadFixtureProject ||
		restore.Binding.Source.Keyspace != target.candidate.Administrator.Keyspace || restore.RestoreJournalID != catalog.restore.tableID ||
		restore.RestoreReleaseSHA256 != catalog.restore.record.digest || restore.Restorer != "fixture_scylla_post_write_restorer" {
		t.Fatal("unexpected v28 fixture decision, project, role or restore journal")
	}
	table := qualifiedTable(target.candidate.Administrator.Keyspace, engineInstanceTable)
	rows := target.admin.QueryWithContext(ctx, "SELECT instance_id,role,TTL(heartbeat_ms) FROM "+table+" LIMIT 2").Consistency(gocql.LocalQuorum).Iter()
	var id, role string
	var ttl int
	found := rows.Scan(&id, &role, &ttl)
	extra := found && rows.Scan(&id, &role, &ttl)
	if err := rows.Close(); err != nil || found != active || extra || found && (role != "worker" || ttl <= 0 || !strings.HasPrefix(id, "fixture-recommission-")) {
		t.Fatal("unexpected Worker heartbeat during workload fixture")
	}
}

// Submit uses the temporary fixture DBA only while the actual Worker is stopped.
// Keep the write-capable fixture wiring private to this test binary.
func TestScyllaRecommissionFixtureSubmit(t *testing.T) {
	candidate, digest, dispatch, id := workloadFixtureInputs(t, "submit")
	cfg := candidate.Administrator
	cfg.Password = os.Getenv(workloadFixtureEnv + "ADMIN_PASSWORD")
	if os.Getenv(workloadFixtureEnv+"ADMIN_USERNAME") != cfg.Username || cfg.Password == "" {
		t.Fatal("missing isolated workload staging credentials")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	session, err := OpenConnection(ctx, cfg)
	if err != nil {
		t.Fatal("could not open isolated workload staging connection")
	}
	defer session.Close()
	runs := versionedRunsRepo(session, cfg.Keyspace, catalogMySQLIssueDispatchVersion)
	target := &mySQLScyllaTarget{candidate: candidate, admin: session, runs: runs}
	requireWorkloadFixtureAuthority(t, ctx, target, digest, false)
	table := func(name string) string { return qualifiedTable(cfg.Keyspace, name) }
	accounts := &AccountsRepo{session: session, table: table(accountsTable), bootstrapTable: table(accountBootstrapTable)}
	projects := &ProjectsRepo{session: session, projects: table(projectTable)}
	runners := &RunnersRepo{session: session, registry: table(runnerRegistryTable), sessions: table(runnerSessionTable),
		scopes: table(runnerByScopeTable), accounts: accounts, projects: projects}
	queue := &FixedAdmissionQueue{session: session, table: table(fixedAdmissionQueueTable), heldIndex: true}
	admission := &FixedAdmissionCoordinator{runs: runs, queue: queue, runners: runners, coalescer: newFixedAdmissionEnqueueCoalescer(queue.enqueueBatchWithConfirmedHead)}
	runner, found := runners.Runner(workloadFixtureRunner)
	if !found || runner.OwnerUserID != workloadFixtureOwner || !slices.Equal(runner.SharedProjectIDs, []string{dispatch.ProjectID}) ||
		!runner.SupportsRecoverableWorkspaceCleanup() || runner.RunLimit != 1 {
		t.Fatal("missing the original registered shared fixture Runner")
	}
	if runner.Status == domain.RunnerStatusOffline {
		// The report fixture deliberately disconnected before sealing. Renew
		// only the original authenticated session to make the pinned dispatch
		// eligible. The real Runner resumes this session to settle the Run.
		now := time.Now().UTC()
		if err := runners.RunnerHeartbeatForSession(runner.ID, runner.SessionTokenHash, runner.Runtimes,
			runner.RunnerVersion, runner.NativeSandboxAvailable, now, now.Add(30*24*time.Hour)); err != nil {
			t.Fatalf("could not renew the original Runner session before dispatch: %v", err)
		}
	}
	workflow := domain.WorkflowDefinition{ID: workloadFixtureFlow, ProjectID: dispatch.ProjectID,
		SandboxSnapshot: domain.RunnerSandbox(domain.SandboxProfile{ID: "fixture-recommission-native", Driver: domain.SandboxDriverNative}),
		Nodes:           []domain.WorkflowNode{{ID: "shell", Name: "Shell", Type: "script", Script: workloadFixtureScript}}}
	proposed := domain.Run{WorkflowID: workflow.ID, WorkflowSnapshot: workflow, Status: "queued",
		ExecutionContext: domain.TelemetryContext{ProjectID: dispatch.ProjectID, ResponsibleUserID: workloadFixtureOwner,
			ExecutionMode: domain.ExecutionModeRunner, ExecutionRunnerID: runner.ID, ExecutionPinned: true, RunnerWorkspaceLayout: domain.RunnerWorkspaceLayoutShared},
		Nodes: map[string]*domain.NodeRun{"shell": {NodeID: "shell", Status: "pending"}}}
	if limit, err := admission.targetLimit(ctx, proposed); err != nil || limit != 1 {
		t.Fatalf("fixture Runner is no longer eligible: %v", err)
	}
	run, created, err := admission.Submit(ctx, proposed, dispatch)
	if err != nil || !created || run.ID != id || run.Status != "queued" || run.AdmissionState != FixedAdmissionQueued {
		t.Fatalf("could not submit one fresh fixed native dispatch: %v", err)
	}
	ticket, found, err := queue.ReadTicket(ctx, runner.ID, id)
	if err != nil || !found || ticket.State != FixedAdmissionQueued {
		t.Fatal("missing durable queued Runner ticket")
	}
	fmt.Printf("RECOMMISSION_WORKLOAD run_id=%s fingerprint=%s\n", id, dispatch.Fingerprint)
}

func TestScyllaRecommissionFixtureComplete(t *testing.T) {
	fixture := openScyllaRecommissionFixtureWorkload(t, "complete")
	completeScyllaRecommissionFixture(t, fixture)
}

type scyllaRecommissionFixtureWorkload struct {
	target              *mySQLScyllaTarget
	stores              MySQLScyllaRecommissionWorkerStores
	ctx                 context.Context
	run                 domain.Run
	digest, fingerprint string
}

func openScyllaRecommissionFixtureWorkload(t *testing.T, phase string) scyllaRecommissionFixtureWorkload {
	t.Helper()
	candidate, digest, dispatch, id := workloadFixtureInputs(t, phase)
	auditor := os.Getenv("MANTIS_EXECUTION_SCYLLADB_RETURN_AUDITOR_PASSWORD")
	worker := os.Getenv("MANTIS_EXECUTION_SCYLLADB_RETURN_RECOMMISSION_WORKER_PASSWORD")
	if auditor == "" || worker == "" || auditor == worker || os.Getenv(workloadFixtureEnv+"ADMIN_PASSWORD") != "" {
		t.Fatal("completion requires only the separate auditor and commissioned Worker credentials")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)
	decision, handoff, intent, err := loadScyllaRecommissionStartup(ctx, candidate, workloadFixtureAuditor, auditor, digest)
	if err != nil || intent.NextWorkerRole != workloadFixtureWorker {
		t.Fatal("could not verify fixture Worker authority")
	}
	target, err := openScyllaWorkerActivationTarget(ctx, candidate, auditor, worker, handoff, intent, decision.DecisionRole)
	if err != nil {
		t.Fatal("could not open the authenticated fixture Worker and observer")
	}
	t.Cleanup(target.admin.Close)
	t.Cleanup(target.recommission.worker.Close)
	requireWorkloadFixtureAuthority(t, ctx, target, digest, true)
	if err := target.checkRecommissionRuntimeRoles(ctx, target.recommission.worker, workloadFixtureWorker); err != nil {
		t.Fatal(err)
	}
	stores, err := target.newRecommissionWorkerStores()
	if err != nil {
		t.Fatal(err)
	}
	run, err := target.runs.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil || run.ID != id || run.WorkflowID != workloadFixtureFlow || run.ExecutionContext.ExecutionRunnerID != workloadFixtureRunner ||
		run.ExecutionContext.ResponsibleUserID != workloadFixtureOwner || len(run.WorkflowSnapshot.Nodes) != 1 ||
		run.WorkflowSnapshot.Nodes[0].Script != workloadFixtureScript || len(run.RepositoryContexts()) != 0 {
		t.Fatal("unexpected workload dispatch")
	}
	return scyllaRecommissionFixtureWorkload{target: target, stores: stores, ctx: ctx, run: run,
		digest: digest, fingerprint: dispatch.Fingerprint}
}

func completeScyllaRecommissionFixture(t *testing.T, fixture scyllaRecommissionFixtureWorkload) {
	t.Helper()
	target, stores, ctx, run := fixture.target, fixture.stores, fixture.ctx, fixture.run
	id := run.ID
	var err error
	claim := func(action, taskID string) domain.RunnerTask {
		t.Helper()
		var task domain.RunnerTask
		waitScyllaRecommissionFixture(t, ctx, "Runner task "+taskID, func() bool {
			var found bool
			task, found, err = stores.Tasks.ClaimRunnerTask(workloadFixtureRunner, []string{"terminal"}, time.Now(), time.Minute, true)
			if err != nil {
				t.Fatal(err)
			}
			return found
		})
		if task.RunID != id || task.ID != taskID || task.RunnerID != workloadFixtureRunner || task.Attempt != 1 || task.Action != action || task.Provider != "terminal" {
			t.Fatal("claimed an unexpected fixture task")
		}
		return task
	}
	identity := strings.Repeat("b", 64)
	scriptID, err := FixedNativeScriptTaskID(id, "shell", 1)
	if err != nil {
		t.Fatal(err)
	}
	task := claim("", scriptID)
	command := domain.BindRepositoryFreeRunScript(workloadFixtureScript)
	script, found, err := target.runs.ReadFixedNativeScript(ctx, id)
	if err != nil || !found || script.Task.ID != task.ID || validateFixedNativeScriptInput(run, script.Task) != nil ||
		task.Command != command || task.Invocation == nil || !task.Invocation.RequireWorkspaceIdentity {
		t.Fatal("unexpected fixed native script input")
	}
	if err := stores.Tasks.StartRunnerTask(task.ID, workloadFixtureRunner, task.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	shell := exec.CommandContext(ctx, "/bin/sh", "-c", command)
	shell.Dir, shell.Env = t.TempDir(), []string{"PATH=/usr/bin:/bin"}
	stdout, err := shell.Output()
	if err != nil || string(stdout) != "recommission-ok" {
		t.Fatal("fixture script did not produce its expected result")
	}
	send := func(task domain.RunnerTask, kind, data string) domain.RunnerTaskEvent {
		t.Helper()
		event := domain.RunnerTaskEvent{Seq: 1, Type: kind, Data: data, Ts: time.Now().UTC()}
		if n, err := stores.Tasks.AppendLeasedRunnerTaskEvents(task.ID, task.RunnerID, task.Attempt, event.Ts, []domain.RunnerTaskEvent{event}); err != nil || n != 1 {
			t.Fatalf("could not append %s Runner diagnostic: %v", kind, err)
		}
		return event
	}
	scriptEvent := send(task, "stdout", string(stdout))
	frontend, evidence := domain.DetectFrontendProject(shell.Dir)
	facts := &domain.RunnerWorkspaceFacts{Frontend: frontend, FrontendEvidence: evidence}
	exit := 0
	if err := stores.Tasks.CompleteRunnerTask(task.ID, workloadFixtureRunner, task.Attempt, domain.RunnerTaskSuccess, &exit, string(stdout), "", nil,
		&domain.RunnerTaskOutputs{WorkspaceIdentity: identity, Facts: facts}, time.Now()); err != nil {
		t.Fatal(err)
	}
	held, found, err := target.runs.ReadFixedRunAdmission(ctx, id)
	if err != nil || !found || held.State != FixedAdmissionHeld {
		t.Fatal("missing held Runner admission")
	}
	cleanup := claim(domain.RunnerTaskActionCleanupRun, nativeCleanupTaskID(held.Ticket, scriptID))
	if cleanup.ExpectedWorkspaceIdentity != identity || cleanup.WorkspaceCleanupGeneration == 0 || cleanup.Workspace != "runs/"+id || cleanup.Command != "" {
		t.Fatal("unexpected cleanup task scope or generation")
	}
	if err := stores.Tasks.StartRunnerTask(cleanup.ID, workloadFixtureRunner, cleanup.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(shell.Dir); err != nil {
		t.Fatal("fixture workspace was not empty after execution")
	}
	cleanupEvent := send(cleanup, "system", "run sandbox and workspace removed")
	outputs := &domain.RunnerTaskOutputs{WorkspaceIdentity: identity, WorkspaceCleanupWitness: strings.Repeat("c", 64)}
	if err := stores.Tasks.CompleteRunnerTask(cleanup.ID, workloadFixtureRunner, cleanup.Attempt, domain.RunnerTaskSuccess, &exit, cleanupEvent.Data, "", nil, outputs, time.Now()); err != nil {
		t.Fatal(err)
	}
	fixture.waitForSettlement(t)
	for taskID, want := range map[string]domain.RunnerTaskEvent{scriptID: scriptEvent, cleanup.ID: cleanupEvent} {
		events := stores.Tasks.RunnerTaskEventsAfter(taskID, 0)
		record, ok := stores.Tasks.RunnerTask(taskID)
		if !ok || record.Status != domain.RunnerTaskSuccess || record.Result != want.Data || len(events) != 1 || events[0] != want {
			t.Fatalf("terminal %s diagnostic or Runner result changed", want.Type)
		}
	}
	fixture.printCompletion(t)
}

// DriveScyllaRecommissionFixtureHTTP lets the external test use the production
// HTTP handlers over the disposable fixture's authenticated stores.
func DriveScyllaRecommissionFixtureHTTP(t *testing.T, drive func(context.Context, MySQLScyllaRecommissionWorkerStores, domain.Run, func())) {
	t.Helper()
	fixture := openScyllaRecommissionFixtureWorkload(t, "http-complete")
	drive(fixture.ctx, fixture.stores, fixture.run, func() { fixture.waitForSettlement(t) })
	fixture.waitForSettlement(t)
	fixture.printCompletion(t)
}

func (fixture scyllaRecommissionFixtureWorkload) waitForSettlement(t *testing.T) {
	t.Helper()
	target, stores, ctx, id := fixture.target, fixture.stores, fixture.ctx, fixture.run.ID
	waitScyllaRecommissionFixture(t, ctx, "terminal Run, cleanup and queue acknowledgement", func() bool {
		current, found, err := target.runs.ReadFixedRunAdmission(ctx, id)
		if err != nil || !found {
			t.Fatalf("could not read workload admission: %v", err)
		}
		if current.State != FixedAdmissionReleased {
			return false
		}
		run := current.Run
		node := run.Nodes["shell"]
		if run.Status != "succeeded" || run.WorkspaceCleanedAt.IsZero() || node == nil || node.Status != "succeeded" ||
			strings.TrimSuffix(node.Output, "\n") != "recommission-ok" || len(run.Artifacts) != 0 {
			t.Fatalf("unexpected final native Run result: status=%q, cleaned=%t", run.Status, !run.WorkspaceCleanedAt.IsZero())
		}
		pending, err := stores.Admission.queue.Pending(ctx, workloadFixtureRunner, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(pending) != 0 {
			return false
		}
		load, err := stores.Admission.queue.Load(ctx, workloadFixtureRunner)
		if err != nil || load.OccupiedRuns != 0 || load.QueuedRuns != 0 {
			t.Fatal("fixture Runner did not release its only admission slot")
		}
		return true
	})
}

func waitScyllaRecommissionFixture(t *testing.T, ctx context.Context, stage string, ready func() bool) {
	t.Helper()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", stage)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (fixture scyllaRecommissionFixtureWorkload) printCompletion(t *testing.T) {
	t.Helper()
	requireWorkloadFixtureAuthority(t, fixture.ctx, fixture.target, fixture.digest, true)
	fmt.Printf("RECOMMISSION_WORKLOAD run_id=%s fingerprint=%s\n", fixture.run.ID, fixture.fingerprint)
}
