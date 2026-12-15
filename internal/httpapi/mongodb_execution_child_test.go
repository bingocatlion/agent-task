// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"
)

func TestMongoExecutionBinaryNestedLOOPKeepsParentWorkspaceAndHubReceipt(t *testing.T) {
	t.Run("automatic", func(t *testing.T) { testMongoExecutionBinaryNestedLOOP(t, true) })
	t.Run("fixed", func(t *testing.T) { testMongoExecutionBinaryNestedLOOP(t, false) })
}

func testMongoExecutionBinaryNestedLOOP(t *testing.T, automatic bool) {
	t.Helper()
	executionBin, runnerBin, hubBin := os.Getenv("MANTIS_EXECUTION_BIN"), os.Getenv("MANTIS_RUNNER_BIN"), os.Getenv("MANTIS_HUB_BIN")
	if executionBin == "" || runnerBin == "" || hubBin == "" {
		t.Skip("provide built MANTIS_EXECUTION_BIN, MANTIS_RUNNER_BIN and MANTIS_HUB_BIN")
	}
	ctx, db := newHTTPMongoExecutionDatabase(t)
	root := t.TempDir()
	uri := os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")
	env := executionBinaryTestEnv(
		"AGENTFLOW_SESSION_SECRET=mongo-child-fixture-only-signing-secret", "AGENTFLOW_ALLOW_SIGNUP=true",
		"AGENTFLOW_DRAIN_TIMEOUT=5s", "AGENTFLOW_BOT_WORKERS_ENABLED=false",
		"AGENTFLOW_CONTROL_TOKEN=mongo-child-fixture-control-secret",
		"MANTIS_EXECUTION_MONGODB_DATABASE="+db.Name(), "MANTIS_EXECUTION_MONGODB_URI="+uri, "MANTIS_EXECUTION_MONGODB_MIGRATION_URI="+uri)
	initialize := exec.CommandContext(ctx, executionBin, "-db-driver", "mongodb", "-db-action", "init")
	initialize.Env, initialize.Dir = env, root
	if output, err := initialize.CombinedOutput(); err != nil {
		t.Fatalf("initialize MongoDB execution catalog: %v\n%s", err, output)
	}
	start := func(name, role string, settings []string) mongoFixtureProcess {
		t.Helper()
		return startMongoFixtureProcess(t, root, name, executionBin, settings,
			"-db-driver", "mongodb", "-role", role, "-addr", "127.0.0.1:0", "-workspaces", filepath.Join(root, "workspaces-"+role))
	}
	address := executionProcessURL(t, ctx, start("nested-api", "api", env))
	workerEnv := append(slices.Clone(env), "AGENTFLOW_API_URL="+address)
	worker := start("nested-worker", "worker", workerEnv)
	executionProcessURL(t, ctx, worker)
	call := mongoExecutionHTTPCall(t, ctx)
	request := func(method, path string, payload any, cookie *http.Cookie, status int, result any) *http.Cookie {
		t.Helper()
		return call(address, method, path, payload, cookie, status, result)
	}
	register := func(login string) (*http.Cookie, int64) {
		t.Helper()
		var outcome struct{ User domain.User }
		cookie := request(http.MethodPost, "/api/auth/register", map[string]string{"login": login, "password": "mongo-child-fixture-password"},
			nil, http.StatusOK, &outcome)
		if outcome.User.ID == 0 || cookie == nil {
			t.Fatal("registration did not issue a persistent account")
		}
		return cookie, outcome.User.ID
	}
	owner, ownerID := register("startup-owner")
	reviewer, reviewerID := register("startup-reviewer")
	viewer, viewerID := register("startup-viewer")
	outsider, _ := register("unrelated-account")
	const projectID, parentWorkflow, childWorkflow, sandboxID = "nested-project", "nested-parent", "nested-child", "nested-native"
	request(http.MethodPut, "/api/projects", domain.Project{ID: projectID, Name: "Nested project", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: reviewerID, Role: domain.ProjectRoleMember}, {UserID: viewerID, Role: domain.ProjectRoleViewer}},
	}, owner, http.StatusOK, nil)
	request(http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, Name: "Nested native", ProjectID: projectID, Driver: domain.SandboxDriverNative},
		owner, http.StatusOK, nil)
	putWorkflow := func(id, name string, nodes []domain.WorkflowNode, edges []domain.WorkflowEdge) {
		t.Helper()
		request(http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: id, Name: name, ProjectID: projectID, SandboxProfileID: sandboxID,
			Nodes: nodes, Edges: edges}, owner, http.StatusOK, nil)
	}
	const proof = "nested-runner-workspace-roundtrip"
	contract := []domain.ArtifactContract{{Name: "child-proof", Path: "child-proof.md", Required: true}}
	putWorkflow(childWorkflow, "Child workflow", []domain.WorkflowNode{
		{ID: "write", Name: "Write proof", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1,
			Script: "set -eu\ntest -f parent-marker\ncp parent-marker child-proof.md", ArtifactOutputs: contract},
		{ID: "gate", Name: "Review", Type: "approval"},
	}, []domain.WorkflowEdge{{ID: "write-gate", Source: "write", Target: "gate", When: "success"}})
	putWorkflow(parentWorkflow, "Parent workflow", []domain.WorkflowNode{
		{ID: "prepare", Name: "Prepare", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1, Script: "printf '%s\\n' '" + proof + "' > parent-marker"},
		{ID: "delegate", Name: "Delegate", Type: "sop", SOPWorkflowID: childWorkflow, MaxAttempts: 1, ArtifactOutputs: contract},
		{ID: "verify", Name: "Verify handoff", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1,
			Script: "set -eu\ncmp parent-marker child-proof.md\ncmp child-proof.md .agentflow/inputs/delegate/child-proof.md\ncat child-proof.md"},
	}, []domain.WorkflowEdge{{ID: "prepare-delegate", Source: "prepare", Target: "delegate", When: "success"},
		{ID: "delegate-verify", Source: "delegate", Target: "verify", When: "success"}})
	var binding struct{ Code string }
	request(http.MethodPost, "/api/runners/bind-codes", map[string]string{}, owner, http.StatusOK, &binding)
	statePath := filepath.Join(root, "nested-runner.json")
	runnerProc := startMongoFixtureProcess(t, root, "nested-runner", runnerBin,
		executionBinaryTestEnv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN="+binding.Code),
		"-server", address, "-name", "nested-runner", "-state", statePath, "-workspace", filepath.Join(root, "runner-work"),
		"-heartbeat", "1s", "-long-poll", "3s", "-auto-update=false")
	var runner struct{ RunnerID string }
	awaitMongoWorkbench(t, ctx, "nested Runner registration", func() bool {
		runnerProc.requireRunning(t)
		state, err := os.ReadFile(statePath)
		return err == nil && json.Unmarshal(state, &runner) == nil && runner.RunnerID != ""
	})
	request(http.MethodPut, "/api/runners/"+runner.RunnerID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
	request(http.MethodPut, "/api/runners/"+runner.RunnerID+"/run-limit", map[string]int{"runLimit": 1}, owner, http.StatusOK, nil)
	var token struct{ Token string }
	request(http.MethodPost, "/api/auth/tokens", map[string]string{"name": "Nested Hub dispatch"}, owner, http.StatusCreated, &token)
	target := runner.RunnerID
	if automatic {
		target = "project-auto"
	}
	hub := launchMongoWorkbenchHub(t, ctx, hubBin, address, projectID, parentWorkflow, target, token.Token)
	var dispatch mongoWorkbenchHubDispatch
	awaitMongoWorkbench(t, ctx, "Hub dispatch of parent workflow", func() bool {
		dispatch = hub.submit()
		return dispatch.RunID != "" && dispatch.TaskID == hub.taskID && dispatch.Key != ""
	})
	lookup := func(id string) domain.Run {
		t.Helper()
		var run domain.Run
		request(http.MethodGet, "/api/runs/"+id, nil, viewer, http.StatusOK, &run)
		if run.Status == "failed" || run.Status == "cancelled" {
			for nodeID, node := range run.Nodes {
				if node != nil && node.Error != "" {
					t.Logf("run %s node %s: %s", id, nodeID, node.Error)
				}
			}
			t.Fatalf("run %s settled unexpectedly: %s", id, run.Status)
		}
		return run
	}
	var child domain.Run
	awaitMongoWorkbench(t, ctx, "child using the only occupied Runner slot", func() bool {
		delegate := lookup(dispatch.RunID).Nodes["delegate"]
		if delegate == nil || delegate.ChildRunID == "" {
			return false
		}
		child = lookup(delegate.ChildRunID)
		gate := child.Nodes["gate"]
		return gate != nil && gate.Status == "waiting_approval"
	})
	placement := child.ExecutionContext
	if placement.ParentRunID != dispatch.RunID || placement.ParentNodeID != "delegate" || placement.WorkspaceRunID != dispatch.RunID ||
		placement.ExecutionRunnerID != runner.RunnerID || placement.ProjectID != projectID || placement.ResponsibleUserID != ownerID {
		t.Fatalf("child did not inherit the parent placement and authority: %+v", placement)
	}
	if automatic && placement.ExecutionPool != domain.ExecutionPoolProjectAuto {
		t.Fatal("the automatically assigned child lost its parent execution pool")
	}
	request(http.MethodGet, "/api/runs/"+child.ID, nil, outsider, http.StatusForbidden, nil)
	decision := domain.HumanDecision{NodeID: "gate", Context: "approved the nested Runner result", Expected: &domain.NodeDecisionExpectation{
		Status: child.Nodes["gate"].Status, Attempt: child.Nodes["gate"].Attempt, ReworkCount: child.Nodes["gate"].ReworkCount,
	}}
	request(http.MethodPost, "/api/runs/"+child.ID+"/approve", decision, viewer, http.StatusForbidden, nil)
	worker.stop()
	executionProcessURL(t, ctx, start("nested-worker-restored", "worker", workerEnv))
	if current := lookup(dispatch.RunID).Nodes["delegate"]; current == nil || current.ChildRunID != child.ID {
		t.Fatal("Worker restart did not preserve the child link")
	}
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") != "" {
		browser := exec.CommandContext(ctx, "node", "../../e2e/mantis/mongodb-execution-approval.mjs")
		browser.Env = append(os.Environ(), "MANTIS_TEST_EXECUTION_URL="+address, "MANTIS_TEST_EXECUTION_PROJECT="+projectID,
			"MANTIS_TEST_EXECUTION_RUN="+child.ID, "MANTIS_TEST_EXECUTION_PARENT="+dispatch.RunID, "MANTIS_TEST_EXECUTION_SKIP_REPLAY=1",
			"MANTIS_TEST_EXECUTION_VIEWER="+viewer.Value, "MANTIS_TEST_EXECUTION_REVIEWER="+reviewer.Value)
		output, err := browser.CombinedOutput()
		var result struct{ ChildNavigation bool }
		if err != nil || json.Unmarshal(output, &result) != nil || !result.ChildNavigation {
			t.Fatalf("MUI navigation and child approval: %v\n%s", err, output)
		}
		t.Logf("packaged Chromium child approval %s", strings.TrimSpace(string(output)))
	} else {
		request(http.MethodPost, "/api/runs/"+child.ID+"/approve", decision, reviewer, http.StatusOK, nil)
	}
	request(http.MethodPost, "/api/runs/"+child.ID+"/approve", decision, reviewer, http.StatusConflict, nil)
	hub.verifyReviewedChecklist(dispatch.RunID, dispatch.Key)
	parent := lookup(dispatch.RunID)
	if parent.Status != "succeeded" || parent.Nodes["delegate"].ChildRunID != child.ID || !strings.Contains(parent.Nodes["verify"].Output, proof) {
		t.Fatal("parent did not finish using the original child's workspace and artifact")
	}
	store, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	children, err := store.DispatchChildRunIDs(parent.ID)
	if err != nil || !slices.Equal(children, []string{child.ID}) {
		t.Fatalf("expected one durable child after Worker replacement, got %v (%v)", children, err)
	}
	registry, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	childTasks := 0
	for _, task := range registry.RunnerTasks() {
		if task.RunID == child.ID && task.NodeID == "write" {
			childTasks++
			if task.RunnerID != runner.RunnerID || task.Status != domain.RunnerTaskSuccess {
				t.Fatal("the nested task did not complete on its parent's Runner")
			}
		}
	}
	if childTasks != 1 {
		t.Fatalf("expected one completed Runner task for the child, got %d", childTasks)
	}
	t.Logf("verified original Hub parent %s and child %s on one Runner workspace", parent.ID, child.ID)
}
