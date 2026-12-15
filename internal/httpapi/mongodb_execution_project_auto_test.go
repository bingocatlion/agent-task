// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"
)

func TestMongoExecutionBinaryProjectAutoAssignsAndRecoversQueue(t *testing.T) {
	executionBin, runnerBin, hubBin := os.Getenv("MANTIS_EXECUTION_BIN"), os.Getenv("MANTIS_RUNNER_BIN"), os.Getenv("MANTIS_HUB_BIN")
	if executionBin == "" || runnerBin == "" || hubBin == "" {
		t.Skip("provide built MANTIS_EXECUTION_BIN, MANTIS_RUNNER_BIN and MANTIS_HUB_BIN")
	}
	ctx, db := newHTTPMongoExecutionDatabase(t)
	root := t.TempDir()
	uri := os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")
	env := executionBinaryTestEnv(
		"AGENTFLOW_SESSION_SECRET=mongo-auto-fixture-only-signing-secret", "AGENTFLOW_ALLOW_SIGNUP=true",
		"AGENTFLOW_DRAIN_TIMEOUT=5s", "AGENTFLOW_BOT_WORKERS_ENABLED=false",
		"AGENTFLOW_CONTROL_TOKEN=mongo-auto-fixture-control-secret",
		"MANTIS_EXECUTION_MONGODB_DATABASE="+db.Name(), "MANTIS_EXECUTION_MONGODB_URI="+uri, "MANTIS_EXECUTION_MONGODB_MIGRATION_URI="+uri)
	init := exec.CommandContext(ctx, executionBin, "-db-driver", "mongodb", "-db-action", "init")
	init.Env, init.Dir = env, root
	if output, err := init.CombinedOutput(); err != nil {
		t.Fatalf("initialize MongoDB execution catalog: %v\n%s", err, output)
	}
	runtimeArgs := func(role, workspace string) []string {
		return []string{"-db-driver", "mongodb", "-role", role, "-addr", "127.0.0.1:0", "-workspaces", filepath.Join(root, workspace)}
	}
	api := startMongoFixtureProcess(t, root, "execution-api", executionBin, env, runtimeArgs("api", "api-workspaces")...)
	address := executionProcessURL(t, ctx, api)
	startWorker := func(name string) mongoFixtureProcess {
		t.Helper()
		worker := startMongoFixtureProcess(t, root, name, executionBin, append(env, "AGENTFLOW_API_URL="+address), runtimeArgs("worker", "worker-workspaces")...)
		executionProcessURL(t, ctx, worker)
		return worker
	}
	worker := startWorker("execution-worker")
	call := mongoExecutionHTTPCall(t, ctx)
	request := func(method, path string, body any, user *http.Cookie, status int, result any) *http.Cookie {
		t.Helper()
		return call(address, method, path, body, user, status, result)
	}
	register := func(login string) (*http.Cookie, int64) {
		t.Helper()
		var outcome struct{ User domain.User }
		cookie := request(http.MethodPost, "/api/auth/register", map[string]string{"login": login, "password": "mongo-auto-fixture-password"},
			nil, http.StatusOK, &outcome)
		if outcome.User.ID == 0 || cookie == nil {
			t.Fatal("registration did not issue a persistent account")
		}
		return cookie, outcome.User.ID
	}
	owner, ownerID := register("startup-owner")
	reviewer, reviewerID := register("startup-reviewer")
	viewer, viewerID := register("startup-viewer")
	const projectID, workflowID, sandboxID = "automatic-project", "automatic-flow", "automatic-native"
	const projectQuery = "?projectId=" + projectID
	request(http.MethodPut, "/api/projects", domain.Project{ID: projectID, Name: "Automatic project", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: reviewerID, Role: domain.ProjectRoleMember}, {UserID: viewerID, Role: domain.ProjectRoleViewer}},
	}, owner, http.StatusOK, nil)
	request(http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, Name: "Automatic native", ProjectID: projectID, Driver: domain.SandboxDriverNative},
		owner, http.StatusOK, nil)
	const proof = "auto-assigned-real-runner-proof"
	request(http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: workflowID, Name: "Automatic flow", ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{{ID: "proof", Name: "Proof", Type: "script", ScriptLanguage: "shell", Script: "printf '%s\\n' '" + proof + "'", MaxAttempts: 1},
			{ID: "gate", Name: "Review", Type: "approval"}},
		Edges: []domain.WorkflowEdge{{ID: "proof-gate", Source: "proof", Target: "gate", When: "success"}},
	}, owner, http.StatusOK, nil)
	startRunner := func(name string) string {
		t.Helper()
		var binding struct{ Code string }
		request(http.MethodPost, "/api/runners/bind-codes", map[string]string{}, owner, http.StatusOK, &binding)
		statePath := filepath.Join(root, name+".json")
		proc := startMongoFixtureProcess(t, root, name, runnerBin, executionBinaryTestEnv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN="+binding.Code),
			"-server", address, "-name", name, "-state", statePath, "-workspace", filepath.Join(root, name+"-work"),
			"-heartbeat", "1s", "-long-poll", "3s", "-auto-update=false")
		var runner struct{ RunnerID string }
		awaitMongoWorkbench(t, ctx, name+" registration", func() bool {
			proc.requireRunning(t)
			state, err := os.ReadFile(statePath)
			return err == nil && json.Unmarshal(state, &runner) == nil && runner.RunnerID != ""
		})
		request(http.MethodPut, "/api/runners/"+runner.RunnerID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
		request(http.MethodPut, "/api/runners/"+runner.RunnerID+"/run-limit", map[string]int{"runLimit": 1}, viewer, http.StatusForbidden, nil)
		request(http.MethodPut, "/api/runners/"+runner.RunnerID+"/run-limit", map[string]int{"runLimit": 1}, owner, http.StatusOK, nil)
		return runner.RunnerID
	}
	first, second := startRunner("automatic-runner-a"), startRunner("automatic-runner-b")
	if first == second {
		t.Fatal("automatic assignment requires two independent Runner registrations")
	}
	lookup := func(id string) domain.Run {
		t.Helper()
		var run domain.Run
		request(http.MethodGet, "/api/runs/"+id, nil, viewer, http.StatusOK, &run)
		return run
	}
	waitGate := func(id, runnerID string) domain.Run {
		t.Helper()
		var run domain.Run
		awaitMongoWorkbench(t, ctx, "Runner "+runnerID+" executing "+id, func() bool {
			run = lookup(id)
			if run.Status == "failed" || run.Status == "cancelled" {
				t.Fatalf("run %s settled before the gate: %s (%+v)", id, run.Status, run.Nodes["proof"])
			}
			node := run.Nodes["gate"]
			return node != nil && node.Status == "waiting_approval"
		})
		node := run.Nodes["proof"]
		if run.ExecutionContext.ExecutionRunnerID != runnerID || node == nil || !strings.Contains(node.Output, proof) {
			t.Fatalf("expected genuine execution on %s: got %s", runnerID, run.ExecutionContext.ExecutionRunnerID)
		}
		return run
	}
	approve := func(run domain.Run) {
		t.Helper()
		gate := run.Nodes["gate"]
		request(http.MethodPost, "/api/runs/"+run.ID+"/approve", domain.HumanDecision{NodeID: gate.NodeID, Context: "approved after automatic dispatch",
			Expected: &domain.NodeDecisionExpectation{Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount}}, reviewer, http.StatusOK, nil)
	}
	startFixed := func(key, runnerID string) domain.Run {
		t.Helper()
		var run domain.Run
		request(http.MethodPost, "/api/runs/dispatch", map[string]string{
			"projectId": projectID, "workflowId": workflowID, "runnerId": runnerID, "dispatchKey": key,
		}, owner, http.StatusCreated, &run)
		return run
	}
	firstHold := waitGate(startFixed("hold-first", first).ID, first)
	request(http.MethodPost, "/api/runs/dispatch", map[string]string{
		"projectId": projectID, "workflowId": workflowID, "assignment": "auto", "dispatchKey": "denied-viewer",
	}, viewer, http.StatusForbidden, nil)
	var secondRunID string
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") != "" {
		browser := exec.CommandContext(ctx, "node", "../../e2e/mantis/mongodb-execution-auto-runner.mjs")
		browser.Env = append(os.Environ(), "MANTIS_TEST_EXECUTION_URL="+address, "MANTIS_TEST_EXECUTION_PROJECT="+projectID,
			"MANTIS_TEST_EXECUTION_OWNER="+owner.Value)
		output, err := browser.CombinedOutput()
		var result struct{ Run string }
		if err != nil || json.Unmarshal(output, &result) != nil || result.Run == "" {
			t.Fatalf("MUI auto dispatch and replay: %v\n%s", err, output)
		}
		secondRunID = result.Run
		t.Logf("packaged Chromium auto dispatch %s", strings.TrimSpace(string(output)))
	} else {
		var run domain.Run
		request(http.MethodPost, "/api/runs/dispatch", map[string]string{"projectId": projectID, "workflowId": workflowID,
			"assignment": "auto", "dispatchKey": "browserless-auto"}, owner, http.StatusCreated, &run)
		secondRunID = run.ID
	}
	secondHold := waitGate(secondRunID, second)
	olderFixed := startFixed("older-fixed", first)
	if olderFixed.Status != "queued" || olderFixed.ExecutionContext.ExecutionRunnerID != first {
		t.Fatal("fixed work did not queue ahead of automatic work on the occupied Runner")
	}
	var token struct{ Token string }
	request(http.MethodPost, "/api/auth/tokens", map[string]string{"name": "Hub dispatch"}, owner, http.StatusCreated, &token)
	hub := launchMongoWorkbenchHub(t, ctx, hubBin, address, projectID, workflowID, "project-auto", token.Token)
	var dispatch mongoWorkbenchHubDispatch
	awaitMongoWorkbench(t, ctx, "Hub automatic dispatch", func() bool {
		dispatch = hub.submit()
		return dispatch.RunID != "" && dispatch.TaskID == hub.taskID && dispatch.Key != ""
	})
	readQueued := func() {
		t.Helper()
		var run domain.Run
		request(http.MethodGet, "/api/runs/by-dispatch-key/"+dispatch.Key+projectQuery, nil, viewer, http.StatusOK, &run)
		if run.ID != dispatch.RunID || run.Status != "queued" || run.ExecutionContext.ExecutionRunnerID != "" ||
			run.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto {
			t.Fatalf("automatic dispatch lost its unbound queue position: %s %s %+v", run.ID, run.Status, run.ExecutionContext)
		}
	}
	readQueued()
	if again := hub.submit(); again.RunID != dispatch.RunID || again.Key != dispatch.Key {
		t.Fatal("replaying the Hub action did not preserve the queued execution identity")
	}
	worker.stop()
	readQueued()
	startWorker("execution-worker-restored")
	approve(firstHold)
	waitGate(olderFixed.ID, first)
	readQueued()
	approve(secondHold)
	assigned := waitGate(dispatch.RunID, second)
	if assigned.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto || !assigned.ExecutionContext.ExecutionPinned {
		t.Fatal("promotion did not preserve the automatic mode or freeze the assigned Runner")
	}
	approve(assigned)
	hub.verifyReviewedChecklist(dispatch.RunID, dispatch.Key)
	approve(waitGate(olderFixed.ID, first))
	runners, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	executions := 0
	for _, task := range runners.RunnerTasks() {
		if task.RunID == dispatch.RunID && task.NodeID == "proof" {
			executions++
			if task.RunnerID != second || task.Status != domain.RunnerTaskSuccess {
				t.Fatal("the automatic dispatch ran on the wrong Runner or did not finish")
			}
		}
	}
	if executions != 1 {
		t.Fatalf("expected exactly one completed task for the original Hub dispatch, got %d", executions)
	}
	t.Logf("dual Runner capacity, fixed FIFO, Worker restart, and Hub writeback verified for %s", dispatch.RunID)
}
