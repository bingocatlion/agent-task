// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	executionrunner "agentflow/internal/runner"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"
)

func TestMongoWorkbenchDispatchApprovalAndReadback(t *testing.T) {
	testMongoWorkbenchDispatch(t, false, "")
}

func TestMongoWorkbenchActualRunnerDispatchAndApproval(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_RUNNER_DAEMON") != "1" {
		t.Skip("set MANTIS_EXECUTION_TEST_MONGODB_RUNNER_DAEMON=1 for real workflow execution")
	}
	testMongoWorkbenchDispatch(t, true, "")
}

func TestMongoHubDispatchActualRunnerApprovalAndTasksWriteback(t *testing.T) {
	binary := os.Getenv("MANTIS_HUB_BIN")
	if binary == "" || os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_RUNNER_DAEMON") != "1" {
		t.Skip("set MANTIS_HUB_BIN and MANTIS_EXECUTION_TEST_MONGODB_RUNNER_DAEMON=1 for the two-service test")
	}
	testMongoWorkbenchDispatch(t, true, binary)
}

func testMongoWorkbenchDispatch(t *testing.T, execute bool, hubBinary string) {
	t.Helper()
	ctx, db := newHTTPMongoExecutionFixture(t)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "mongo-workbench-http-fixture-only-secret")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	t.Setenv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN", "")
	accounts, err := executionmongo.OpenAccountsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := executionmongo.OpenTokensRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	assets, err := executionmongo.OpenAssetsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	workflows, err := executionmongo.OpenWorkflowsRepo(ctx, db, executionmongo.WorkflowLookups{Sandbox: assets.LookupWorkflowSandbox})
	if err != nil {
		t.Fatal(err)
	}
	instances, err := executionmongo.OpenEngineInstancesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	lifecycle, err := executionmongo.NewFixedTargetLifecycle(runs, executionmongo.FixedTargetSettings{})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sql.Close)
	newAPI := func(instance string, worker bool) http.Handler {
		t.Helper()
		e := engine.NewWithExecutionRuntime(sql, runtime.NewManager(t.TempDir()), workflows, assets,
			engine.ExecutionConfiguration{Projects: projects, Accounts: accounts, Runners: runners},
			engine.ExecutionRuntimeStores{Lifecycle: lifecycle, Instances: instances, Artifacts: runs, Timeline: runs, Workspaces: runs})
		e.ConfigureExecution(instance, instance, time.Minute, worker)
		apiCtx, stop := context.WithCancel(ctx)
		router, background := NewWithNotificationsAndBackground(apiCtx, sql, e, nil, "", "", notification.New(sql), BackgroundOptions{
			ExecutionStorage: ExecutionHTTPStorage{Runs: runs, Projects: projects, Accounts: accounts, Tokens: tokens, Workflows: workflows},
		})
		var maintenanceDone <-chan struct{}
		t.Cleanup(func() {
			stop()
			background.Stop()
			if worker {
				drain, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancel()
				if err := e.Drain(drain); err != nil {
					t.Error("drain execution worker:", err)
				}
				select {
				case <-maintenanceDone:
				case <-drain.Done():
					t.Error("execution workspace maintenance did not stop before database cleanup")
				}
			}
		})
		if worker {
			e.ConfigureControl(engine.ControlConfig{Role: "all"})
			e.StartInstanceHeartbeat(apiCtx)
			maintenanceDone = e.StartMaintenance(apiCtx)
			e.StartClaimLoop(apiCtx)
		}
		return router
	}
	newAccount := func(login string) domain.User {
		t.Helper()
		account, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil {
			t.Fatal(err)
		}
		return account
	}
	owner := newAccount("mongo-workbench-owner")
	reviewer := newAccount("mongo-workbench-reviewer")
	viewer := newAccount("mongo-workbench-viewer")
	outsider := newAccount("mongo-workbench-outsider")
	const projectID, workflowID, sandboxID, gateID = "fixture-team", "approve-from-web", "native-fixture", "review"
	if err := projects.PutProject(domain.Project{ID: projectID, Name: "Fixture team", OwnerID: owner.ID, Members: []domain.ProjectMember{
		{UserID: reviewer.ID, Role: domain.ProjectRoleMember}, {UserID: viewer.ID, Role: domain.ProjectRoleViewer},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := assets.PutSandbox(domain.SandboxProfile{ID: sandboxID, Name: "Fixture native", ProjectID: projectID, Driver: domain.SandboxDriverNative}); err != nil {
		t.Fatal(err)
	}
	definition := domain.WorkflowDefinition{ID: workflowID, Name: "Approval fixture", ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{{ID: gateID, Name: "Review", Type: "approval"}}}
	const marker = "mongo-workbench-execution-proof"
	if execute {
		definition.Nodes = append([]domain.WorkflowNode{{ID: "proof", Name: "Execution proof", Type: "script", ScriptLanguage: "shell",
			Script: "printf '%s\\n' '" + marker + "'", MaxAttempts: 1}}, definition.Nodes...)
		definition.Edges = []domain.WorkflowEdge{{ID: "proof-review", Source: "proof", Target: gateID, When: "success"}}
	}
	if _, err := workflows.SaveWorkflow(definition); err != nil {
		t.Fatal(err)
	}
	api := newAPI("mongo-http-dispatch", execute)
	var runnerID, executionURL string
	if execute {
		runnerID, executionURL = startMongoWorkbenchRunner(t, ctx, api, owner, runners)
	} else {
		runnerID = registerMongoWorkbenchRunner(t, api, owner, tokens)
	}
	check := func(handler http.Handler, user domain.User, method, path, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		res := doJSONAsUser(t, handler, user, method, path, body)
		if res.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, res.Code, status, res.Body.String())
		}
		return res
	}
	check(api, owner, http.MethodPut, "/api/runners/"+runnerID+"/shared-projects", `{"projectIds":["fixture-team"]}`, http.StatusOK)
	dispatchBody, err := json.Marshal(map[string]string{"projectId": projectID, "runnerId": runnerID,
		"workflowId": workflowID, "dispatchKey": "mongo-review-fixture", "input": "dispatch from web"})
	if err != nil {
		t.Fatal(err)
	}
	check(api, viewer, http.MethodPost, "/api/runs/dispatch", string(dispatchBody), http.StatusForbidden)
	var initial domain.Run
	dispatchKey := "mongo-review-fixture"
	var hub *mongoWorkbenchHub
	if hubBinary != "" {
		hub = startMongoWorkbenchHub(t, ctx, hubBinary, executionURL, projectID, workflowID, runnerID, owner, tokens)
		var receipt mongoWorkbenchHubDispatch
		awaitMongoWorkbench(t, ctx, "Hub binding the original task to its execution run", func() bool {
			receipt = hub.submit()
			if receipt.TaskID != hub.taskID || receipt.Status == "failed" || receipt.Status == "cancelled" {
				t.Fatalf("Hub returned an invalid dispatch association: %+v", receipt)
			}
			return receipt.RunID != "" && receipt.Key != ""
		})
		dispatchKey = receipt.Key
		var found bool
		initial, found = runs.RunView(receipt.RunID)
		if !found {
			t.Fatal("run from the Hub dispatch is absent from MongoDB")
		}
	} else {
		created := check(api, owner, http.MethodPost, "/api/runs/dispatch", string(dispatchBody), http.StatusCreated)
		if err := json.Unmarshal(created.Body.Bytes(), &initial); err != nil {
			t.Fatal(err)
		}
	}
	if initial.ID == "" || initial.ExecutionContext.ExecutionRunnerID != runnerID {
		t.Fatal("dispatch did not preserve Runner binding")
	}
	if _, found := sql.RunState(initial.ID); found {
		t.Fatal("fixed web dispatch wrote to the unrelated SQL store")
	}
	api = newAPI("mongo-http-approval", false)
	if hub != nil {
		if reply := hub.submit(); reply.RunID != initial.ID || reply.Key != dispatchKey || reply.TaskID != hub.taskID {
			t.Fatalf("Hub dispatch replay changed identity: %+v", reply)
		}
	} else {
		replayed := check(api, owner, http.MethodPost, "/api/runs/dispatch", string(dispatchBody), http.StatusCreated)
		var replay domain.Run
		if err := json.Unmarshal(replayed.Body.Bytes(), &replay); err != nil || replay.ID != initial.ID {
			t.Fatal("replay across API instances changed the run ID")
		}
	}
	runPath := "/api/runs/" + initial.ID
	lookup := "/api/runs/by-dispatch-key/" + dispatchKey + "?projectId=" + projectID
	check(api, outsider, http.MethodGet, lookup, "", http.StatusForbidden)
	check(api, outsider, http.MethodGet, runPath, "", http.StatusForbidden)
	check(api, viewer, http.MethodGet, lookup, "", http.StatusOK)
	check(api, viewer, http.MethodGet, runPath, "", http.StatusOK)
	if execute {
		awaitMongoWorkbench(t, ctx, "real Runner and approval gate", func() bool {
			waiting, found := runs.RunView(initial.ID)
			if !found || waiting.Nodes[gateID] == nil || waiting.Nodes["proof"] == nil {
				return false
			}
			if waiting.Status == "failed" || waiting.Nodes["proof"].Status == "failed" {
				t.Fatalf("real Runner workflow failed: status=%s node=%+v", waiting.Status, waiting.Nodes["proof"])
			}
			return waiting.Status == "waiting" && waiting.Nodes[gateID].Status == "waiting_approval" &&
				waiting.Nodes["proof"].Status == "succeeded" && strings.Contains(waiting.Nodes["proof"].Output, marker)
		})
	} else {
		// This control-plane fixture initializes the gate directly. The real
		// Runner case above reaches the same state through worker execution.
		waiting, found := runs.RunState(initial.ID)
		if !found || waiting.Nodes[gateID] == nil {
			t.Fatal("Mongo dispatch did not create the approval node")
		}
		waiting.Status = "waiting"
		waiting.Nodes[gateID].Status, waiting.Nodes[gateID].Attempt = "waiting_approval", 1
		if err := runs.PutRun(waiting); err != nil {
			t.Fatal(err)
		}
	}
	check(api, viewer, http.MethodGet, runPath+"/control", "", http.StatusOK)
	observed := check(api, viewer, http.MethodGet, runPath+"/wait?timeoutSec=0", "", http.StatusOK)
	var wait runWaitResult
	if err := json.Unmarshal(observed.Body.Bytes(), &wait); err != nil || wait.Status != "waiting" || wait.ProjectID != projectID {
		t.Fatalf("incorrect wait receipt: %s", observed.Body.String())
	}
	waitingResponse := check(api, reviewer, http.MethodGet, runPath, "", http.StatusOK)
	var waitingView domain.Run
	if err := json.Unmarshal(waitingResponse.Body.Bytes(), &waitingView); err != nil || waitingView.Nodes[gateID] == nil ||
		waitingView.Nodes[gateID].Status != "waiting_approval" {
		t.Fatalf("detail did not return the current approval gate: %s", waitingResponse.Body.String())
	}
	gate := waitingView.Nodes[gateID]
	decision, err := json.Marshal(domain.HumanDecision{NodeID: gateID, Context: "accepted in browser", Expected: &domain.NodeDecisionExpectation{
		Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount,
	}})
	if err != nil {
		t.Fatal(err)
	}
	check(api, viewer, http.MethodPost, runPath+"/approve", string(decision), http.StatusForbidden)
	check(api, reviewer, http.MethodPost, runPath+"/approve", string(decision), http.StatusOK)
	check(api, reviewer, http.MethodPost, runPath+"/approve", string(decision), http.StatusConflict)
	readback := check(api, viewer, http.MethodGet, runPath, "", http.StatusOK)
	var approved domain.Run
	if err := json.Unmarshal(readback.Body.Bytes(), &approved); err != nil || approved.ID != initial.ID || approved.Nodes[gateID] == nil ||
		approved.Nodes[gateID].Approval == nil || approved.Nodes[gateID].Approval.UserID != reviewer.ID {
		t.Fatalf("approval did not persist for the original run: %s", readback.Body.String())
	}
	var artifactID string
	for _, artifact := range approved.Artifacts {
		if artifact.Path == "decision.md" {
			artifactID = artifact.ID
			if artifact.Content != "" {
				t.Fatal("run detail unexpectedly includes full artifact content")
			}
		}
	}
	if artifactID == "" {
		t.Fatal("run detail omitted the decision file")
	}
	download := check(api, viewer, http.MethodGet, runPath+"/artifacts/"+artifactID, "", http.StatusOK)
	if !strings.Contains(download.Body.String(), "accepted in browser") {
		t.Fatal("download omitted the persisted approval note")
	}
	if execute {
		awaitMongoWorkbench(t, ctx, "terminal run and Runner task receipt", func() bool {
			final, found := runs.RunView(initial.ID)
			if !found || final.Status != "succeeded" || final.AdmissionState != "released" {
				return false
			}
			for _, task := range runners.RunnerTasks() {
				if task.RunID == initial.ID && task.NodeID == "proof" && task.RunnerID == runnerID &&
					task.Status == domain.RunnerTaskSuccess && strings.Contains(task.Result, marker) {
					return true
				}
			}
			return false
		})
	}
	if hub != nil {
		hub.verifyReviewedChecklist(initial.ID, dispatchKey)
	}
}

func registerMongoWorkbenchRunner(t *testing.T, api http.Handler, owner domain.User, tokens *executionmongo.TokensRepo) string {
	t.Helper()
	const rawToken = "fixture-runner-registration-token"
	digest := sha256.Sum256([]byte(rawToken))
	if err := tokens.PutAPIToken(domain.APIToken{ID: "fixture-runner", UserID: owner.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
		t.Fatal(err)
	}
	registered := requestWithHeaders(t, api, http.MethodPost, "/runners/register", map[string]string{
		"name": "Fixture Runner", "version": "99.0.0", "os": "darwin", "arch": "arm64",
	}, map[string]string{"Authorization": "Bearer " + rawToken})
	var runner struct{ RunnerID string }
	if err := json.Unmarshal(registered.Body.Bytes(), &runner); registered.Code != http.StatusOK || err != nil || runner.RunnerID == "" {
		t.Fatalf("register Runner via execution route: status=%d response=%s", registered.Code, registered.Body.String())
	}
	return runner.RunnerID
}

func startMongoWorkbenchRunner(t *testing.T, ctx context.Context, api http.Handler, owner domain.User, runners *executionmongo.RunnersRepo) (string, string) {
	t.Helper()
	bound := doJSONAsUser(t, api, owner, http.MethodPost, "/api/runners/bind-codes", "{}")
	var binding struct{ Code string }
	if err := json.Unmarshal(bound.Body.Bytes(), &binding); bound.Code != http.StatusOK || err != nil || binding.Code == "" {
		t.Fatalf("issue test Runner binding: status=%d", bound.Code)
	}
	server := httptest.NewServer(api)
	t.Cleanup(server.Close)
	root := t.TempDir()
	statePath := filepath.Join(root, "state.json")
	daemon, err := executionrunner.New(executionrunner.Config{ServerURL: server.URL, BootstrapToken: binding.Code,
		Name: "mongo-workbench-shell", StatePath: statePath, DefaultWorkspaceRoot: filepath.Join(root, "workspaces"),
		HeartbeatInterval: time.Second, LongPollTimeout: 2 * time.Second, DisableAutoUpdate: true})
	if err != nil {
		t.Fatal(err)
	}
	daemonCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	var daemonErr error
	go func() {
		defer close(done)
		daemonErr = daemon.Run(daemonCtx)
	}()
	t.Cleanup(func() {
		stop()
		select {
		case <-done:
			if daemonErr != nil {
				t.Error("Runner daemon exited:", daemonErr)
			}
		case <-time.After(8 * time.Second):
			t.Error("Runner daemon did not stop after cancellation")
		}
	})
	var id string
	awaitMongoWorkbench(t, ctx, "Runner registering and reporting the terminal runtime", func() bool {
		select {
		case <-done:
			t.Fatalf("Runner daemon stopped before registration: %v", daemonErr)
		default:
		}
		raw, err := os.ReadFile(statePath)
		if err != nil {
			return false
		}
		var state struct{ RunnerID string }
		if err := json.Unmarshal(raw, &state); err != nil || state.RunnerID == "" {
			return false
		}
		runner, found := runners.Runner(state.RunnerID)
		if !found || runner.OwnerUserID != owner.ID || runner.Status != domain.RunnerStatusOnline || !runner.SupportsProvider("terminal") {
			return false
		}
		id = runner.ID
		return true
	})
	return id, server.URL
}

func awaitMongoWorkbench(t *testing.T, ctx context.Context, label string, ready func() bool) {
	t.Helper()
	awaitMongoWorkbenchWithin(t, ctx, 24*time.Second, label, ready)
}

func awaitMongoWorkbenchWithin(t *testing.T, ctx context.Context, timeout time.Duration, label string, ready func() bool) {
	t.Helper()
	capped, stop := context.WithTimeout(ctx, timeout)
	defer stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-capped.Done():
			t.Fatalf("timed out waiting for %s", label)
		case <-ticker.C:
		}
	}
}
