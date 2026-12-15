// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore/scylladb"
)

func TestScyllaExecutionBinaryProjectAutoMUIAndHubKeepOriginalDispatch(t *testing.T) {
	executionBin, runnerBin, hubBin := os.Getenv("MANTIS_EXECUTION_BIN"), os.Getenv("MANTIS_RUNNER_BIN"), os.Getenv("MANTIS_HUB_BIN")
	if executionBin == "" || runnerBin == "" || hubBin == "" {
		t.Skip("provide built MANTIS_EXECUTION_BIN, MANTIS_RUNNER_BIN and MANTIS_HUB_BIN")
	}
	_, writer, _, keyspace := newScyllaHTTPFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	t.Cleanup(cancel)
	root := t.TempDir()
	env := scyllaBinaryEnv(keyspace, "AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_ALLOW_SIGNUP=true")
	startAPI := func(name string) string {
		t.Helper()
		process := startMongoFixtureProcess(t, root, name, executionBin, env,
			"-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0")
		return executionProcessURL(t, ctx, process)
	}
	base, peer := startAPI("scylla-auto-api-a"), startAPI("scylla-auto-api-b")
	call := mongoExecutionHTTPCall(t, ctx)
	var identity struct{ User domain.User }
	owner := call(base, http.MethodPost, "/api/auth/register", map[string]string{"login": "scylla-auto-fixture-owner",
		"password": "scylla-auto-local-fixture-passphrase"}, nil, http.StatusOK, &identity)
	if owner == nil || identity.User.ID <= 0 {
		t.Fatal("Scylla API did not issue the owner session")
	}
	var capabilities struct{ RunnerAutoAssignmentEnabled bool }
	call(peer, http.MethodGet, "/api/auth/current", nil, owner, http.StatusOK, &capabilities)
	if !capabilities.RunnerAutoAssignmentEnabled {
		t.Fatal("Scylla API did not advertise project automatic assignment in the session")
	}
	capabilities.RunnerAutoAssignmentEnabled = false
	call(peer, http.MethodGet, "/api/capabilities", nil, nil, http.StatusUnauthorized, nil)
	call(peer, http.MethodGet, "/api/capabilities", nil, owner, http.StatusOK, &capabilities)
	if !capabilities.RunnerAutoAssignmentEnabled {
		t.Fatal("Scylla API did not advertise project automatic assignment during bootstrap")
	}
	const projectID, workflowID, sandboxID = "scylla-project-auto", "scylla-auto-workflow", "scylla-auto-sandbox"
	call(base, http.MethodPut, "/api/projects", domain.Project{ID: projectID, Name: "Automatic Runner project", OwnerID: identity.User.ID}, owner, http.StatusOK, nil)
	call(base, http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, ProjectID: projectID,
		Name: "Native proof", Driver: domain.SandboxDriverNative}, owner, http.StatusOK, nil)
	call(base, http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: workflowID, ProjectID: projectID, Name: "Automatic flow", SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{
			{ID: "proof", Type: "script", Name: "Proof", Script: "printf 'original automatic run' > proof.txt",
				ArtifactOutputs: []domain.ArtifactContract{{Name: "proof", Path: "proof.txt", Required: true}}},
			{ID: "gate", Type: "approval", Name: "Review"},
		},
		Edges: []domain.WorkflowEdge{{ID: "proof-gate", Source: "proof", Target: "gate", When: "success"}},
	}, owner, http.StatusOK, nil)
	call(base, http.MethodPost, "/api/workflows/"+workflowID+"/publish", nil, owner, http.StatusOK, nil)

	accounts := requireNativeHTTPStore(t, func() (*scylladb.AccountsRepo, error) {
		return scylladb.OpenAccountsRepo(ctx, writer, keyspace)
	})
	projects := requireNativeHTTPStore(t, func() (*scylladb.ProjectsRepo, error) {
		return scylladb.OpenProjectsRepo(ctx, writer, keyspace)
	})
	runners := requireNativeHTTPStore(t, func() (*scylladb.RunnersRepo, error) {
		return scylladb.OpenRunnersRepo(ctx, writer, keyspace, accounts, projects)
	})
	startRunner := func() string {
		t.Helper()
		var binding struct{ Code string }
		call(base, http.MethodPost, "/api/runners/bind-codes", nil, owner, http.StatusOK, &binding)
		_, id := startBoundScyllaNativeRunner(t, ctx, runnerBin, base, binding.Code, runners, identity.User.ID)
		if err := runners.SetOwnedRunnerRunLimit(ctx, id, identity.User.ID, 1); err != nil {
			t.Fatal(err)
		}
		call(base, http.MethodPut, "/api/runners/"+id+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
		return id
	}
	firstRunner := startRunner()
	startWorker := func(name string) mongoFixtureProcess {
		t.Helper()
		worker := startMongoFixtureProcess(t, root, name, executionBin, env,
			"-db-driver=scylladb", "-role=worker", "-worker-concurrency=2", "-addr=127.0.0.1:0")
		awaitMongoWorkbench(t, ctx, name+" ready", func() bool {
			worker.requireRunning(t)
			return strings.Contains(worker.logs(), "ScyllaDB execution Worker ready")
		})
		return worker
	}
	initial := startWorker("scylla-auto-initial-worker")
	dispatch := func(key, runnerID string) domain.Run {
		t.Helper()
		payload := map[string]string{"projectId": projectID, "workflowId": workflowID, "dispatchKey": key}
		if runnerID == "" {
			payload["assignment"] = "auto"
		} else {
			payload["runnerId"] = runnerID
		}
		var run domain.Run
		call(base, http.MethodPost, "/api/runs/dispatch", payload, owner, http.StatusCreated, &run)
		return run
	}
	read := func(id string) domain.Run {
		t.Helper()
		var run domain.Run
		call(peer, http.MethodGet, "/api/runs/"+id, nil, owner, http.StatusOK, &run)
		return run
	}
	waitGate := func(id, runnerID string) domain.Run {
		t.Helper()
		var run domain.Run
		awaitMongoWorkbench(t, ctx, "original run reaches native approval on "+runnerID, func() bool {
			run = read(id)
			if domain.TerminalRunStatus(run.Status) {
				t.Fatalf("run %s ended before approval: %s", run.ID, run.Status)
			}
			return run.Status == "waiting" && run.Nodes["gate"] != nil && run.Nodes["gate"].Status == "waiting_approval"
		})
		if run.ExecutionContext.ExecutionRunnerID != runnerID || run.Nodes["proof"] == nil || run.Nodes["proof"].Attempt != 1 {
			t.Fatalf("unexpected Runner or attempt for %s: %s/%+v", id, run.ExecutionContext.ExecutionRunnerID, run.Nodes["proof"])
		}
		return run
	}
	approve := func(run domain.Run) {
		t.Helper()
		node := run.Nodes["gate"]
		call(peer, http.MethodPost, "/api/runs/"+run.ID+"/approve", domain.HumanDecision{NodeID: "gate", Context: "Verified the original proof",
			Expected: &domain.NodeDecisionExpectation{Status: node.Status, Attempt: node.Attempt, ReworkCount: node.ReworkCount}}, owner, http.StatusOK, nil)
	}
	holding := waitGate(dispatch("held-fixed-run", firstRunner).ID, firstRunner)
	call(peer, http.MethodPost, "/api/runs/dispatch", map[string]string{"projectId": projectID, "workflowId": workflowID,
		"dispatchKey": "invalid-both-targets", "runnerId": firstRunner, "assignment": "auto"}, owner, http.StatusBadRequest, nil)

	var manualID, manualKey string
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") != "" {
		browser := exec.CommandContext(ctx, "node", "../../e2e/mantis/mongodb-execution-auto-runner.mjs")
		browser.Env = append(os.Environ(), "MANTIS_TEST_EXECUTION_URL="+base, "MANTIS_TEST_EXECUTION_PROJECT="+projectID,
			"MANTIS_TEST_EXECUTION_OWNER="+owner.Value)
		output, err := browser.CombinedOutput()
		var result struct{ Run, DispatchKey string }
		if err != nil || json.Unmarshal(output, &result) != nil || result.Run == "" || result.DispatchKey == "" {
			t.Fatalf("MUI automatic dispatch and lost-response replay: %v\n%s", err, output)
		}
		manualID, manualKey = result.Run, result.DispatchKey
		t.Logf("packaged Chromium project automatic assignment: %s", strings.TrimSpace(string(output)))
	} else {
		manualKey = "manual-project-auto"
		manual := dispatch(manualKey, "")
		manualID = manual.ID
		if replay := dispatch(manualKey, ""); replay.ID != manualID {
			t.Fatalf("manual automatic dispatch replay changed %s to %s", manualID, replay.ID)
		}
	}
	waitQueued := func(id, key string) domain.Run {
		t.Helper()
		var run domain.Run
		call(peer, http.MethodGet, "/api/runs/by-dispatch-key/"+key+"?projectId="+url.QueryEscape(projectID), nil, owner, http.StatusOK, &run)
		if run.ID != id || run.Status != "queued" || run.ExecutionContext.ExecutionRunnerID != "" ||
			run.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto || run.QueueEnteredAt.IsZero() {
			t.Fatalf("expected an unassigned queued automatic dispatch: id=%s status=%s target=%+v", run.ID, run.Status, run.ExecutionContext)
		}
		return run
	}
	manualQueued := waitQueued(manualID, manualKey)
	secondRunner := startRunner()
	manual := waitGate(manualID, secondRunner)
	if !manual.QueueEnteredAt.Equal(manualQueued.QueueEnteredAt) {
		t.Fatal("manual assignment changed its original queue order")
	}
	olderFixed := dispatch("older-fixed-run", firstRunner)
	if olderFixed.Status != "queued" || olderFixed.ExecutionContext.ExecutionRunnerID != firstRunner {
		t.Fatalf("fixed run did not retain its named target: %+v", olderFixed.ExecutionContext)
	}

	var token struct{ Token string }
	call(base, http.MethodPost, "/api/auth/tokens", map[string]string{"name": "Hub automatic dispatch"}, owner, http.StatusCreated, &token)
	if token.Token == "" {
		t.Fatal("execution API did not issue the Hub dispatch token")
	}
	hub := launchMongoWorkbenchHub(t, ctx, hubBin, base, projectID, workflowID, domain.ExecutionPoolProjectAuto, token.Token)
	var receipt mongoWorkbenchHubDispatch
	awaitMongoWorkbench(t, ctx, "Hub automatic dispatch is durably queued", func() bool {
		receipt = hub.submit()
		return receipt.RunID != "" && receipt.TaskID == hub.taskID && receipt.Key != ""
	})
	hubQueued := waitQueued(receipt.RunID, receipt.Key)
	initial.stop()
	firstWorker := startWorker("scylla-auto-successor-a")
	secondWorker := startWorker("scylla-auto-successor-b")
	approve(holding)
	fifo := waitGate(olderFixed.ID, firstRunner)
	waitQueued(receipt.RunID, receipt.Key)
	approve(manual)
	hubRun := waitGate(receipt.RunID, secondRunner)
	if !hubRun.QueueEnteredAt.Equal(hubQueued.QueueEnteredAt) || hubRun.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto {
		t.Fatal("replacement Workers changed Hub dispatch identity or queue order")
	}
	if !slices.ContainsFunc(hubRun.Artifacts, func(artifact domain.Artifact) bool { return artifact.Name == "proof" }) {
		t.Fatal("automatic native execution did not return its original Runner artifact")
	}
	approve(hubRun)
	hub.verifyReviewedChecklist(receipt.RunID, receipt.Key)
	approve(fifo)
	firstWorker.requireRunning(t)
	secondWorker.requireRunning(t)
	t.Logf("Scylla project automatic assignment preserved manual Run %s and Hub task %s Run %s dispatch %s", manual.ID, hub.taskID, receipt.RunID, receipt.Key)
}
