// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
)

func (f mysqlScyllaHandoffFixture) environment(source string) []string {
	cfg := f.cli.config
	env := []string{
		scyllaMigrationSourceEnv + "=" + source,
		executionScyllaEnv + "HOSTS=" + cfg["HOST"], executionScyllaEnv + "PORT=" + cfg["PORT"],
		executionScyllaEnv + "DATACENTER=" + cfg["DATACENTER"], executionScyllaEnv + "KEYSPACE=" + cfg["KEYSPACE"],
		executionScyllaEnv + "TLS_SERVER_NAME=" + cfg["SERVER_NAME"], executionScyllaEnv + "CA_FILE=" + cfg["CA_FILE"],
		scyllaOfflineEnv + "ADMIN_USERNAME=" + cfg["ADMIN_USERNAME"], scyllaOfflineEnv + "ADMIN_PASSWORD=" + cfg["ADMIN_PASSWORD"],
		scyllaOfflineEnv + "STAGE_USERNAME=" + cfg["STAGE_USERNAME"], scyllaOfflineEnv + "VERIFY_USERNAME=" + cfg["VERIFY_USERNAME"],
		scyllaOfflineVerifyPasswordEnv + "=" + cfg["VERIFY_PASSWORD"], "AGENTFLOW_SESSION_SECRET=" + rand.Text(),
	}
	return env
}

func (f mysqlScyllaHandoffFixture) provisionWorker(t *testing.T) string {
	t.Helper()
	role := fmt.Sprintf("%q", f.intent.RuntimeRole)
	password := rand.Text()
	f.query(t, "CREATE ROLE "+role+" WITH LOGIN=true AND SUPERUSER=false AND PASSWORD='"+password+"'")
	keyspace := fmt.Sprintf("%q", f.candidate.Administrator.Keyspace)
	f.query(t, "GRANT SELECT ON KEYSPACE "+keyspace+" TO "+role)
	for _, name := range scylladb.MySQLScyllaWorkerGrantTables() {
		f.query(t, "GRANT MODIFY ON TABLE "+keyspace+"."+name+" TO "+role)
	}
	return password
}

func (f mysqlScyllaHandoffFixture) worker(ctx context.Context, role, password, authorization, genericRole, genericPassword string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, f.cli.binary, "-db-driver=scylladb", "-role=worker", "-worker-concurrency=1")
	cmd.Dir = f.cli.workdir
	cmd.Env = append(f.environment(f.cli.source),
		"AGENTFLOW_INSTANCE_ID=fixture-mysql-scylla-handoff",
		executionScyllaEnv+"WORKER_POLL_INTERVAL=100ms",
		executionScyllaEnv+"USERNAME="+genericRole, executionScyllaEnv+"PASSWORD="+genericPassword,
		scyllaHandoffWorkerEnv+"USERNAME="+role, scyllaHandoffWorkerEnv+"PASSWORD="+password,
		scyllaHandoffWorkerEnv+"AUTHORIZATION_SHA256="+authorization)
	if role != "" {
		cmd.Env = append(cmd.Env, scyllaHandoffWorkerEnv+"CANDIDATE_SHA256="+f.intent.Stage.TargetIdentitySHA256)
	}
	return cmd
}

func (f mysqlScyllaHandoffFixture) assertPrivateWorkerLog(t *testing.T, body []byte, passwords ...string) {
	t.Helper()
	for _, secret := range append(f.cli.secrets, passwords...) {
		if secret != "" && bytes.Contains(body, []byte(secret)) {
			t.Fatal("the native ScyllaDB Worker output exposed a fixture credential")
		}
	}
}

func (f mysqlScyllaHandoffFixture) rejectWorker(t *testing.T, role, password, authorization, genericRole, genericPassword, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	body, err := f.worker(ctx, role, password, authorization, genericRole, genericPassword).CombinedOutput()
	f.assertPrivateWorkerLog(t, body, password, genericPassword)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || ctx.Err() != nil || !bytes.Contains(body, []byte(want)) {
		t.Fatalf("expected native Worker refusal containing %q: %v %s", want, err, body)
	}
	instances, err := scylladb.OpenEngineInstancesRepo(ctx, f.admin, f.candidate.Administrator.Keyspace)
	if err != nil || instances.HasLiveWorker() {
		t.Fatalf("a refused Worker left a live heartbeat: %v", err)
	}
}

func (f mysqlScyllaHandoffFixture) runWorker(t *testing.T, password, authorization string) domain.Run {
	t.Helper()
	return f.runWorkerScenario(t, password, authorization, f.seedNewNativeRun, nil)
}

func (f mysqlScyllaHandoffFixture) runWorkerScenario(t *testing.T, password, authorization string,
	seed func(*testing.T, scyllaRunStores) domain.Run, settle func(context.Context, scyllaRunStores, domain.Run),
) domain.Run {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	keyspace := f.candidate.Administrator.Keyspace
	instances, err := scylladb.OpenEngineInstancesRepo(ctx, f.admin, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	core, err := openScyllaRunStores(ctx, f.admin, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	run := seed(t, core)
	taskID, err := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
	if err != nil {
		t.Fatal(err)
	}
	cfg := f.candidate.Administrator
	cfg.Username, cfg.Password = f.intent.RuntimeRole, password
	runtime, err := scylladb.OpenConnection(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	for _, statement := range []string{
		"DELETE FROM " + f.table("mysql_handoff") + " WHERE scope='isolated-settled-project-worker'",
		"DELETE FROM " + f.table("mysql_stage_claim") + " WHERE scope='offline'",
		"DELETE FROM " + f.table("mysql_run_publications") + " WHERE project_id=?",
		"DELETE FROM " + f.table("mysql_run_aliases") + " WHERE run_id=?",
		"DELETE FROM " + f.table("schema_history") + " WHERE version=24",
	} {
		var args []any
		if strings.Contains(statement, "project_id=?") {
			args = append(args, f.intent.Stage.ProjectID)
		}
		if strings.Contains(statement, "run_id=?") {
			args = append(args, myScyllaFixtureRun)
		}
		if err := runtime.QueryWithContext(ctx, statement, args...).Exec(); err == nil || !strings.Contains(strings.ToLower(err.Error()), "permission") {
			t.Fatalf("the restricted Worker role could not prove its evidence write denial: %v", err)
		}
	}
	runtimeRuns, err := scylladb.OpenRunsRepo(ctx, runtime, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runtimeRuns.RequestRunCancel(myScyllaFixtureRun); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("the runtime mutation path did not reject the imported Run ID: %v", err)
	}

	cmd := f.worker(ctx, f.intent.RuntimeRole, password, authorization, "", "")
	var body bytes.Buffer
	cmd.Stdout, cmd.Stderr = &body, &body
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	finished := false
	defer func() {
		if !finished {
			_ = cmd.Process.Kill()
			<-done
		}
		f.assertPrivateWorkerLog(t, body.Bytes(), password)
	}()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		claim, found, err := core.runs.ReadCurrentFixedWorkerClaim(ctx, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		if found && claim.State == scylladb.FixedWorkerClaimGranted && strings.HasPrefix(claim.WorkerID, "fixture-mysql-scylla-handoff-") && instances.HasLiveWorker() {
			if reverseRowsShellChain(run.WorkflowSnapshot) {
				tasks, err := core.tasks.ActiveRunnerTasksForRun(run.ID)
				if err != nil {
					t.Fatal(err)
				}
				if len(tasks) == 1 && tasks[0].NodeID == "shell" && tasks[0].RunID == run.ID {
					break
				}
			} else if task, ok := core.tasks.RunnerTask(taskID); ok && task.RunID == run.ID && task.ID == taskID {
				break
			}
		}
		select {
		case err := <-done:
			finished = true
			f.assertPrivateWorkerLog(t, body.Bytes(), password)
			t.Fatalf("native Worker exited before writing the exact same-project Runner task: %v %s", err, body.String())
		case <-ctx.Done():
			t.Fatal("native Worker did not publish its heartbeat, claim and same-project Runner task")
		case <-tick.C:
		}
	}
	if settle != nil {
		settle(ctx, core, run)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		finished = true
		if err != nil {
			f.assertPrivateWorkerLog(t, body.Bytes(), password)
			t.Fatalf("guarded Worker did not stop cleanly: %v %s", err, body.String())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if instances.HasLiveWorker() {
		t.Fatal("guarded Worker did not retire its heartbeat")
	}
	return run
}

func (f mysqlScyllaHandoffFixture) seedNewNativeRun(t *testing.T, core scyllaRunStores) domain.Run {
	t.Helper()
	workflow := domain.WorkflowDefinition{ID: "fixture-scylla-handoff-flow", ProjectID: f.intent.Stage.ProjectID,
		SandboxSnapshot: domain.RunnerSandbox(domain.SandboxProfile{ID: "fixture-handoff-native", Driver: domain.SandboxDriverNative}),
		Nodes:           []domain.WorkflowNode{{ID: "shell", Name: "Shell", Type: "script", Script: "printf 'hello\n'"}}}
	return f.seedNativeHandoffWorkflow(t, core, workflow)
}

func (f mysqlScyllaHandoffFixture) seedNativeHandoffWorkflow(t *testing.T, core scyllaRunStores, workflow domain.WorkflowDefinition) domain.Run {
	t.Helper()
	ctx := t.Context()
	proposed := f.prepareNativeHandoffRun(t, core, workflow)
	run, created, err := core.admission.Submit(ctx, proposed, runstore.Dispatch{ProjectID: f.intent.Stage.ProjectID,
		DispatchKey: "new-native-after-handoff", Fingerprint: strings.Repeat("e", 64)})
	if err != nil || !created {
		t.Fatalf("could not submit the new same-project native Run after authorization: %v", err)
	}
	return run
}

func (f mysqlScyllaHandoffFixture) nativeRunnerSessionHash() string {
	if f.recommissionRunnerSession == "" {
		return strings.Repeat("c", 64)
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(f.recommissionRunnerSession)))
}

func (f mysqlScyllaHandoffFixture) prepareNativeHandoffRun(t *testing.T, core scyllaRunStores, workflow domain.WorkflowDefinition) domain.Run {
	t.Helper()
	ctx := t.Context()
	now := time.Now().UTC()
	expires := now.Add(15 * time.Minute)
	project, runner := f.intent.Stage.ProjectID, "fixture-scylla-handoff-runner"
	os, arch := "darwin", "arm64"
	if f.recommissionRunnerSession != "" {
		os, arch = runtime.GOOS, runtime.GOARCH
	}
	machine := domain.Runner{ID: runner, OwnerUserID: myScyllaFixtureUser, OS: os, Arch: arch,
		SessionTokenHash: f.nativeRunnerSessionHash(), SessionExpiresAt: &expires,
		RunnerVersion: domain.RunnerVersionRecoverableWorkspaceCleanup,
		Status:        domain.RunnerStatusOnline, LastSeenAt: &now, NativeSandboxAvailable: true,
		Runtimes: []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}}
	if reverseRowsShellChain(workflow) {
		machine.RunnerVersion = domain.RunnerVersionBoundScriptChain
	}
	for _, node := range workflow.Nodes {
		if node.Type == "approval" && node.RejectTo != "" {
			machine.RunnerVersion = domain.RunnerVersionBoundScriptRework
		}
	}
	if err := core.runners.RegisterRunner(machine, false); err != nil {
		t.Fatal(err)
	}
	if err := core.runners.SetRunnerSharedProjects(runner, myScyllaFixtureUser, []string{project}); err != nil {
		t.Fatal(err)
	}
	if err := core.runners.SetOwnedRunnerRunLimit(ctx, runner, myScyllaFixtureUser, 1); err != nil {
		t.Fatal(err)
	}
	nodes := make(map[string]*domain.NodeRun, len(workflow.Nodes))
	for _, node := range workflow.Nodes {
		nodes[node.ID] = &domain.NodeRun{NodeID: node.ID, Status: "pending"}
	}
	return domain.Run{WorkflowID: workflow.ID, WorkflowSnapshot: workflow, Status: "queued",
		ExecutionContext: domain.TelemetryContext{ProjectID: project, ResponsibleUserID: myScyllaFixtureUser,
			ExecutionMode: domain.ExecutionModeRunner, ExecutionRunnerID: runner, ExecutionPinned: true,
			RunnerWorkspaceLayout: domain.RunnerWorkspaceLayoutShared},
		Nodes: nodes}
}
