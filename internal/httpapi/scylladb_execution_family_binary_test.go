// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBinaryNestedLOOPKeepsWorkspaceAndHubReceipt(t *testing.T) {
	exerciseScyllaExecutionBinaryNestedLOOP(t, "approved")
}

func TestScyllaExecutionBinaryNestedLOOPCancelsOriginalHubTask(t *testing.T) {
	exerciseScyllaExecutionBinaryNestedLOOP(t, "cancelled")
}

func TestScyllaExecutionBinaryNestedLOOPAutomaticallyPlacesOriginalHubTask(t *testing.T) {
	exerciseScyllaExecutionBinaryNestedLOOP(t, "automatic")
}

func TestScyllaExecutionBinaryNestedLOOPFailsOriginalHubTask(t *testing.T) {
	exerciseScyllaExecutionBinaryNestedLOOP(t, "failed")
}

func exerciseScyllaExecutionBinaryNestedLOOP(t *testing.T, scenario string) {
	t.Helper()
	automatic := scenario == "automatic"
	cancelRunning := scenario == "cancelled"
	failFirstScript := scenario == "failed"
	executionBin, runnerBin, hubBin := os.Getenv("MANTIS_EXECUTION_BIN"), os.Getenv("MANTIS_RUNNER_BIN"), os.Getenv("MANTIS_HUB_BIN")
	if executionBin == "" || runnerBin == "" || hubBin == "" {
		t.Skip("provide built MANTIS_EXECUTION_BIN, MANTIS_RUNNER_BIN and MANTIS_HUB_BIN")
	}
	ctx, writer, _, keyspace := newScyllaHTTPFixtureWithDeadlines(t, 4*time.Minute, 30*time.Second)
	dir := t.TempDir()
	env := scyllaBinaryEnv(keyspace, "AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_ALLOW_SIGNUP=true", "AGENTFLOW_INSTANCE_ID=family-original-worker")
	installScyllaFamilyFixtureCatalog(t, ctx, writer, keyspace, executionBin, env)
	api := startMongoFixtureProcess(t, dir, "family-api", executionBin, env, "-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0")
	base := executionProcessURL(t, ctx, api)
	call := mongoExecutionHTTPCall(t, ctx)
	register := func(login string) (*http.Cookie, int64) {
		t.Helper()
		var result struct{ User domain.User }
		cookie := call(base, http.MethodPost, "/api/auth/register",
			map[string]string{"login": login, "password": "scylla-fixture-only-passphrase"}, nil, http.StatusOK, &result)
		if cookie == nil || result.User.ID <= 0 {
			t.Fatalf("Scylla API did not register fixture user %q", login)
		}
		return cookie, result.User.ID
	}
	owner, ownerID := register("family-owner")
	reviewer, reviewerID := register("family-reviewer")
	viewer, viewerID := register("family-viewer")
	const projectID, parentID, childID, sandboxID = "scylla-family", "family-parent", "family-child", "family-sandbox"
	call(base, http.MethodPut, "/api/projects", domain.Project{ID: projectID, Name: "Native family fixture", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: reviewerID, Role: domain.ProjectRoleMember}, {UserID: viewerID, Role: domain.ProjectRoleViewer}}},
		owner, http.StatusOK, nil)
	call(base, http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, Name: "Native family sandbox",
		ProjectID: projectID, Driver: domain.SandboxDriverNative}, owner, http.StatusOK, nil)
	child := domain.WorkflowDefinition{ID: childID, Name: "Child LOOP", ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{
			{ID: "write", Type: "script", ScriptLanguage: "shell", Script: "printf once >> shared.txt; printf child-complete", MaxAttempts: 1,
				ArtifactOutputs: []domain.ArtifactContract{{Name: "shared output", Path: "shared.txt", Required: true}}},
			{ID: "review", Type: "approval", TaskPrompt: "Check the original child workspace"},
		},
		Edges: []domain.WorkflowEdge{{ID: "write-review", Source: "write", Target: "review", When: "success"}},
	}
	if cancelRunning {
		child.Nodes[0].Script = "printf started > running.txt; /bin/sleep 180; printf unexpected-completion"
	}
	if failFirstScript {
		child.Nodes[0].Script = "printf failed > shared.txt; printf first-child-script-failed; exit 23"
	}
	parent := domain.WorkflowDefinition{ID: parentID, Name: "Parent LOOP", ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{
			{ID: "child", Type: "sop", SOPWorkflowID: childID},
			{ID: "verify", Type: "script", ScriptLanguage: "shell",
				Script: "[ \"$(/bin/cat shared.txt)\" = once ] || exit 24; printf original-workspace-resumed", MaxAttempts: 1},
		},
		Edges: []domain.WorkflowEdge{{ID: "child-verify", Source: "child", Target: "verify", When: "success"}},
	}
	publish := func(workflow domain.WorkflowDefinition) {
		t.Helper()
		call(base, http.MethodPut, "/api/workflows", workflow, owner, http.StatusOK, nil)
		call(base, http.MethodPost, "/api/workflows/"+workflow.ID+"/publish", nil, owner, http.StatusOK, nil)
	}
	publish(child)
	publish(parent)
	var integration struct{ Token string }
	call(base, http.MethodPost, "/api/auth/tokens", map[string]string{"name": "Family Hub dispatch"}, owner, http.StatusCreated, &integration)
	if integration.Token == "" {
		t.Fatal("expected real Hub API credentials")
	}
	accounts, err := scylladb.OpenAccountsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := scylladb.OpenProjectsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := scylladb.OpenRunnersRepo(ctx, writer, keyspace, accounts, projects)
	if err != nil {
		t.Fatal(err)
	}
	type boundRunner struct {
		id, dir, workspace string
		process            mongoFixtureProcess
		start              func(string, string) mongoFixtureProcess
	}
	bindRunner := func(process string) boundRunner {
		t.Helper()
		var binding struct{ Code string }
		call(base, http.MethodPost, "/api/runners/bind-codes", map[string]string{}, owner, http.StatusOK, &binding)
		if binding.Code == "" {
			t.Fatal("expected a real Runner binding")
		}
		dir := t.TempDir()
		workspace := filepath.Join(dir, "workspace")
		start := scyllaFamilyRunnerStarter(t, runnerBin, base, dir, workspace)
		target := boundRunner{dir: dir, workspace: workspace, start: start, process: start(process, binding.Code)}
		awaitMongoWorkbench(t, ctx, "real Runner binds and negotiates nested execution", func() bool {
			target.process.requireRunning(t)
			target.id = scyllaFamilyFixtureRunnerID(t, dir)
			if target.id == "" {
				return false
			}
			registered, found := runners.Runner(target.id)
			return found && registered.OwnerUserID == ownerID && registered.Status == domain.RunnerStatusOnline && registered.SupportsFamilyTasks
		})
		if automatic || failFirstScript {
			if err := runners.SetOwnedRunnerRunLimit(ctx, target.id, ownerID, 1); err != nil {
				t.Fatal(err)
			}
		}
		call(base, http.MethodPut, "/api/runners/"+target.id+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
		return target
	}
	selected := bindRunner("family-runner")
	worker := startMongoFixtureProcess(t, dir, "family-worker", executionBin, env,
		"-db-driver=scylladb", "-role=worker", "-worker-concurrency=1", "-addr=127.0.0.1:0")
	platformTarget := selected.id
	var holderPath string
	if automatic {
		const holderID = "occupied-family-runner-slot"
		publish(domain.WorkflowDefinition{ID: holderID, Name: "Hold the original Runner", ProjectID: projectID, SandboxProfileID: sandboxID,
			Nodes: []domain.WorkflowNode{
				{ID: "hold", Type: "script", ScriptLanguage: "shell", Script: "printf occupied", MaxAttempts: 1},
				{ID: "gate", Type: "approval", TaskPrompt: "Keep the first Runner occupied"},
			},
			Edges: []domain.WorkflowEdge{{ID: "hold-gate", Source: "hold", Target: "gate", When: "success"}},
		})
		var holding domain.Run
		call(base, http.MethodPost, "/api/runs/dispatch", map[string]string{"projectId": projectID, "workflowId": holderID,
			"runnerId": selected.id, "dispatchKey": "occupied-family-runner"}, owner, http.StatusCreated, &holding)
		holderPath = "/api/runs/" + holding.ID
		awaitMongoWorkbench(t, ctx, "first real Runner holds its only execution slot", func() bool {
			call(base, http.MethodGet, holderPath, nil, owner, http.StatusOK, &holding)
			return holding.ExecutionContext.ExecutionRunnerID == selected.id && holding.AdmissionState == "held" &&
				holding.Nodes["gate"] != nil && holding.Nodes["gate"].Status == "waiting_approval"
		})
		platformTarget = domain.ExecutionPoolProjectAuto
	}
	hub := launchMongoWorkbenchHub(t, ctx, hubBin, base, projectID, parentID, platformTarget, integration.Token)
	var receipt mongoWorkbenchHubDispatch
	awaitMongoWorkbench(t, ctx, "original Hub task dispatches the nested LOOP", func() bool {
		worker.requireRunning(t)
		receipt = hub.submit()
		if receipt.Status == "failed" && (!failFirstScript || receipt.RunID == "") {
			t.Fatalf("native family dispatch failed: %+v", receipt)
		}
		return receipt.RunID != "" && receipt.Key != "" && receipt.TaskID == hub.taskID
	})

	var queuedAt time.Time
	var firstRunnerID string
	if automatic {
		firstRunnerID = selected.id
		lookup := "/api/runs/by-dispatch-key/" + url.PathEscape(receipt.Key) + "?projectId=" + url.QueryEscape(projectID)
		var queued domain.Run
		call(base, http.MethodGet, lookup, nil, viewer, http.StatusOK, &queued)
		if queued.ID != receipt.RunID || queued.Status != "queued" || queued.ExecutionContext.ExecutionRunnerID != "" ||
			queued.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto || queued.QueueEnteredAt.IsZero() {
			t.Fatalf("automatic Hub family did not remain queued behind a full Runner: %q, %q", queued.Status, queued.ExecutionContext.ExecutionRunnerID)
		}
		queuedAt = queued.QueueEnteredAt
		selected = bindRunner("family-auto-second-runner")
		if selected.id == firstRunnerID {
			t.Fatal("the second Runner reused the occupied Runner identity")
		}
	}
	runner, runnerID, runnerDir, runnerWorkspace, startRunner := selected.process, selected.id, selected.dir, selected.workspace, selected.start
	if cancelRunning {
		verifyScyllaBinaryFamilyCancellation(t, ctx, base, executionBin, dir, env, runnerWorkspace, runnerID, projectID,
			receipt, hub, worker, runner, reviewer, viewer)
		return
	}

	if failFirstScript {
		verifyScyllaBinaryFamilyFailure(t, ctx, base, runnerWorkspace, runnerID, projectID, receipt, hub, worker, runner, viewer)
		const followupID = "family-slot-release-probe"
		publish(domain.WorkflowDefinition{ID: followupID, Name: "Released Runner slot", ProjectID: projectID, SandboxProfileID: sandboxID,
			Nodes: []domain.WorkflowNode{{ID: "probe", Type: "script", ScriptLanguage: "shell", Script: "printf released-slot", MaxAttempts: 1}}})
		var next domain.Run
		call(base, http.MethodPost, "/api/runs/dispatch", map[string]string{"projectId": projectID, "workflowId": followupID,
			"runnerId": runnerID, "dispatchKey": followupID}, owner, http.StatusCreated, &next)
		if next.ID == "" || next.ID == receipt.RunID {
			t.Fatal("a new dispatch did not receive its own Run")
		}
		awaitMongoWorkbench(t, ctx, "the original Runner takes another dispatch in its only slot", func() bool {
			call(base, http.MethodGet, "/api/runs/"+next.ID, nil, viewer, http.StatusOK, &next)
			return next.Status == "succeeded" && next.ExecutionContext.ExecutionRunnerID == runnerID && !next.WorkspaceCleanedAt.IsZero()
		})
		t.Logf("real Runner failed the first child script for run %s and original Hub task %s, cleaned the workspace and reused the slot", receipt.RunID, hub.taskID)
		return
	}

	parentPath := "/api/runs/" + receipt.RunID
	var root, waiting domain.Run
	var childPath string
	awaitMongoWorkbench(t, ctx, "original child writes the shared workspace and reaches approval", func() bool {
		runner.requireRunning(t)
		call(base, http.MethodGet, parentPath, nil, viewer, http.StatusOK, &root)
		if domain.TerminalRunStatus(root.Status) {
			t.Fatalf("nested LOOP ended before review: %s, %+v", root.Status, root.Nodes["child"])
		}
		if root.Nodes["child"] == nil || root.Nodes["child"].ChildRunID == "" {
			return false
		}
		childPath = "/api/runs/" + root.Nodes["child"].ChildRunID
		call(base, http.MethodGet, childPath, nil, viewer, http.StatusOK, &waiting)
		return waiting.Nodes["review"] != nil && waiting.Nodes["review"].Status == "waiting_approval"
	})
	if waiting.ExecutionContext.ParentRunID != root.ID || waiting.ExecutionContext.WorkspaceRunID != root.ID ||
		waiting.Nodes["write"].Status != "succeeded" || root.Nodes["verify"].Status != "pending" || len(waiting.Artifacts) != 1 {
		t.Fatal("child lost its parent workspace, script result or approval fence")
	}
	if automatic && (root.ExecutionContext.ExecutionRunnerID != runnerID || waiting.ExecutionContext.ExecutionRunnerID != runnerID ||
		root.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto || waiting.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto ||
		!root.QueueEnteredAt.Equal(queuedAt)) {
		t.Fatal("automatic placement changed the original queue order, scope or child Runner")
	}
	var artifact string
	call(base, http.MethodGet, childPath+"/artifacts/"+url.PathEscape(waiting.Artifacts[0].ID), nil, viewer, http.StatusOK, &artifact)
	if artifact != "once" {
		t.Fatalf("unexpected child artifact: %q", artifact)
	}
	lookup := "/api/runs/by-dispatch-key/" + url.PathEscape(receipt.Key) + "?projectId=" + url.QueryEscape(projectID)
	type dispatchStatus struct {
		ID      string `json:"id"`
		Settled bool   `json:"dispatchSettled"`
	}
	var status dispatchStatus
	call(base, http.MethodGet, lookup, nil, viewer, http.StatusOK, &status)
	if status.ID != receipt.RunID || status.Settled {
		t.Fatal("the original dispatch settled while the child still awaited review")
	}

	runDir := filepath.Join(runnerWorkspace, "runs", root.ID)
	worker.stop()
	runner.stop()
	if content, err := os.ReadFile(filepath.Join(runDir, "workspace", "shared.txt")); err != nil || string(content) != "once" {
		t.Fatalf("Runner restart lost the original workspace: %q, %v", content, err)
	}
	peer := startMongoFixtureProcess(t, dir, "family-peer-api", executionBin, env, "-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0")
	peerBase := executionProcessURL(t, ctx, peer)
	decision := domain.HumanDecision{NodeID: "review", Context: "Original child artifact checked",
		Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: waiting.Nodes["review"].Attempt}}
	call(peerBase, http.MethodPost, childPath+"/approve", decision, viewer, http.StatusForbidden, nil)
	call(peerBase, http.MethodPost, childPath+"/approve", decision, reviewer, http.StatusOK, nil)
	call(base, http.MethodPost, childPath+"/approve", decision, reviewer, http.StatusConflict, nil)

	runner = startRunner("family-runner-restarted", "")
	secondEnv := append(append([]string{}, env...), "AGENTFLOW_INSTANCE_ID=family-successor-worker")
	worker = startMongoFixtureProcess(t, dir, "family-worker-restarted", executionBin, secondEnv,
		"-db-driver=scylladb", "-role=worker", "-worker-concurrency=1", "-addr=127.0.0.1:0")
	awaitMongoWorkbench(t, ctx, "successor Worker and restarted Runner settle the original dispatch", func() bool {
		worker.requireRunning(t)
		runner.requireRunning(t)
		call(peerBase, http.MethodGet, lookup, nil, reviewer, http.StatusOK, &status)
		return status.ID == receipt.RunID && status.Settled
	})
	call(peerBase, http.MethodGet, parentPath, nil, viewer, http.StatusOK, &root)
	call(peerBase, http.MethodGet, childPath, nil, viewer, http.StatusOK, &waiting)
	if root.Status != "succeeded" || root.Nodes["verify"].Status != "succeeded" || !strings.Contains(root.Nodes["verify"].Output, "original-workspace-resumed") ||
		root.Nodes["child"].ChildRunID != waiting.ID || root.WorkspaceCleanedAt.IsZero() ||
		scyllaFamilyFixtureRunnerID(t, runnerDir) != runnerID || waiting.Nodes["write"].Attempt != 1 ||
		waiting.Nodes["review"].Approval == nil || waiting.Nodes["review"].Approval.UserID != reviewerID {
		t.Fatalf("settled family did not preserve its original Run, workspace and reviewer: %q, %q", root.Status, root.Nodes["verify"].Output)
	}
	assertScyllaFamilyCleanupWitness(t, runnerWorkspace, root.ID, runnerID)
	hub.verifyReviewedChecklist(receipt.RunID, receipt.Key)
	if automatic {
		var holder domain.Run
		call(peerBase, http.MethodGet, holderPath, nil, viewer, http.StatusOK, &holder)
		if holder.ExecutionContext.ExecutionRunnerID != firstRunnerID || holder.Nodes["gate"].Status != "waiting_approval" {
			t.Fatal("automatic completion disturbed the occupied Runner or its waiting approval")
		}
		call(peerBase, http.MethodPost, holderPath+"/approve", domain.HumanDecision{NodeID: "gate",
			Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: holder.Nodes["gate"].Attempt}}, reviewer, http.StatusOK, nil)
		awaitMongoWorkbench(t, ctx, "first Runner releases its independently approved slot", func() bool {
			call(peerBase, http.MethodGet, holderPath, nil, viewer, http.StatusOK, &holder)
			return holder.Status == "succeeded" && !holder.WorkspaceCleanedAt.IsZero()
		})
		t.Logf("real Scylla automatic placement used the second Runner for run %s and preserved the first Runner slot", receipt.RunID)
	}
	t.Logf("real Scylla API, Worker and native Runner approved run %s for original Hub task %s", receipt.RunID, receipt.TaskID)
}

func verifyScyllaBinaryFamilyCancellation(t *testing.T, ctx context.Context, base, executionBin, dir string,
	env []string, workspace, runnerID, projectID string, receipt mongoWorkbenchHubDispatch, hub *mongoWorkbenchHub,
	worker, runner mongoFixtureProcess, reviewer, viewer *http.Cookie,
) {
	t.Helper()
	call := mongoExecutionHTTPCall(t, ctx)
	parentPath := "/api/runs/" + receipt.RunID
	runDir := filepath.Join(workspace, "runs", receipt.RunID)
	var root domain.Run
	awaitMongoWorkbench(t, ctx, "real Runner starts the child shell on the original workspace", func() bool {
		runner.requireRunning(t)
		worker.requireRunning(t)
		call(base, http.MethodGet, parentPath, nil, viewer, http.StatusOK, &root)
		marker, err := os.ReadFile(filepath.Join(runDir, "workspace", "running.txt"))
		return err == nil && string(marker) == "started" && root.Nodes["child"] != nil && root.Nodes["child"].ChildRunID != ""
	})
	childID := root.Nodes["child"].ChildRunID
	peer := startMongoFixtureProcess(t, dir, "family-cancel-api", executionBin, env,
		"-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0")
	peerBase := executionProcessURL(t, ctx, peer)
	var writerControls, viewerControls struct{ AllowedActions []string }
	call(peerBase, http.MethodGet, parentPath+"/control", nil, reviewer, http.StatusOK, &writerControls)
	call(peerBase, http.MethodGet, parentPath+"/control", nil, viewer, http.StatusOK, &viewerControls)
	if !slices.Contains(writerControls.AllowedActions, "runs_cancel") || slices.Contains(viewerControls.AllowedActions, "runs_cancel") {
		t.Fatalf("family cancellation action did not follow the project role: %v, %v", writerControls.AllowedActions, viewerControls.AllowedActions)
	}
	call(peerBase, http.MethodPost, parentPath+"/cancel", nil, viewer, http.StatusForbidden, nil)
	worker.stop()
	hub.command("dispatch-reconcile", "-url", hub.url, "-project", "demo",
		"-request-id", "mongo-workbench-dispatch", "-action", "cancel", "-control-request-id", "cancel-original-nested-loop")
	call(peerBase, http.MethodPost, parentPath+"/cancel", nil, reviewer, http.StatusOK, nil)
	lookup := "/api/runs/by-dispatch-key/" + url.PathEscape(receipt.Key) + "?projectId=" + url.QueryEscape(projectID)
	var dispatch struct {
		ID, Status      string
		CancelRequested bool `json:"cancelRequested"`
		Settled         bool `json:"dispatchSettled"`
	}
	call(peerBase, http.MethodGet, lookup, nil, viewer, http.StatusOK, &dispatch)
	if dispatch.ID != receipt.RunID || !dispatch.CancelRequested || dispatch.Settled {
		t.Fatalf("original cancellation settled without its Worker: %+v", dispatch)
	}
	if _, err := os.Stat(runDir); err != nil {
		t.Fatalf("original workspace was removed before reconciliation: %v", err)
	}
	nextEnv := append(append([]string{}, env...), "AGENTFLOW_INSTANCE_ID=family-cancel-successor")
	worker = startMongoFixtureProcess(t, dir, "family-cancel-worker", executionBin, nextEnv,
		"-db-driver=scylladb", "-role=worker", "-worker-concurrency=1", "-addr=127.0.0.1:0")
	awaitMongoWorkbench(t, ctx, "replacement Worker settles the original nested cancellation after cleanup", func() bool {
		worker.requireRunning(t)
		runner.requireRunning(t)
		call(peerBase, http.MethodGet, lookup, nil, viewer, http.StatusOK, &dispatch)
		return dispatch.ID == receipt.RunID && dispatch.Status == "cancelled" && dispatch.Settled
	})
	var child domain.Run
	call(peerBase, http.MethodGet, parentPath, nil, viewer, http.StatusOK, &root)
	call(peerBase, http.MethodGet, "/api/runs/"+childID, nil, viewer, http.StatusOK, &child)
	if root.Nodes["child"].ChildRunID != childID || root.Nodes["verify"].Attempt != 0 || root.WorkspaceCleanedAt.IsZero() ||
		child.Nodes["write"].Status != "cancelled" || child.Nodes["write"].Attempt != 1 || child.Nodes["review"].Attempt != 0 ||
		strings.Contains(child.Nodes["write"].Output, "unexpected-completion") {
		t.Fatal("original child was not stopped or a downstream node started after cancellation")
	}
	assertScyllaFamilyCleanupWitness(t, workspace, root.ID, runnerID)
	awaitMongoWorkbench(t, ctx, "settled nested cancellation blocks the original Hub task", func() bool {
		result := hub.submit()
		return result.Status == "cancelled" && result.RunID == receipt.RunID && result.Key == receipt.Key && result.TaskID == hub.taskID
	})
	var task struct{ Status string }
	hub.request(http.MethodGet, "/projects/demo/tasks/"+hub.taskID, hub.ownerToken, nil, &task)
	if task.Status != "blocked" {
		t.Fatalf("Hub task status after nested cancellation = %q, want blocked", task.Status)
	}
	hub.command("sync", "-url", hub.url, "-project", "demo", "-change", "mongo-proof", "-file", hub.checklist)
	if text, err := os.ReadFile(hub.checklist); err != nil || string(text) != mongoWorkbenchChecklist {
		t.Fatalf("cancelled nested LOOP changed the original checklist: %v", err)
	}
	t.Logf("true Runner cancellation retained %s for Hub task %s and remained unsettled until its replacement Worker cleaned the workspace", receipt.RunID, hub.taskID)
}

func verifyScyllaBinaryFamilyFailure(t *testing.T, ctx context.Context, base, workspace, runnerID, projectID string,
	receipt mongoWorkbenchHubDispatch, hub *mongoWorkbenchHub, worker, runner mongoFixtureProcess, viewer *http.Cookie,
) {
	t.Helper()
	call := mongoExecutionHTTPCall(t, ctx)
	lookup := "/api/runs/by-dispatch-key/" + url.PathEscape(receipt.Key) + "?projectId=" + url.QueryEscape(projectID)
	var dispatch struct {
		ID, Status string
		Settled    bool `json:"dispatchSettled"`
	}
	awaitMongoWorkbench(t, ctx, "first child failure settles the original dispatch after cleanup", func() bool {
		worker.requireRunning(t)
		runner.requireRunning(t)
		call(base, http.MethodGet, lookup, nil, viewer, http.StatusOK, &dispatch)
		return dispatch.ID == receipt.RunID && dispatch.Status == "failed" && dispatch.Settled
	})
	var root, child domain.Run
	call(base, http.MethodGet, "/api/runs/"+receipt.RunID, nil, viewer, http.StatusOK, &root)
	if root.Nodes["child"].ChildRunID == "" {
		t.Fatal("the failed Run lost its original child")
	}
	call(base, http.MethodGet, "/api/runs/"+root.Nodes["child"].ChildRunID, nil, viewer, http.StatusOK, &child)
	if root.Status != "failed" || root.WorkspaceCleanedAt.IsZero() || root.Nodes["verify"].Attempt != 0 ||
		child.Status != "failed" || child.ExecutionContext.WorkspaceRunID != root.ID || child.Nodes["write"].Status != "failed" ||
		child.Nodes["write"].Attempt != 1 || !strings.Contains(child.Nodes["write"].Output, "first-child-script-failed") || child.Nodes["review"].Attempt != 0 {
		t.Fatal("first failure lost its original output or advanced downstream nodes")
	}
	assertScyllaFamilyCleanupWitness(t, workspace, root.ID, runnerID)
	awaitMongoWorkbench(t, ctx, "the original Hub task reflects the first child failure", func() bool {
		result := hub.submit()
		return result.Status == "failed" && result.RunID == receipt.RunID && result.Key == receipt.Key && result.TaskID == hub.taskID
	})
	var task struct{ Status string }
	hub.request(http.MethodGet, "/projects/demo/tasks/"+hub.taskID, hub.ownerToken, nil, &task)
	if task.Status != "blocked" {
		t.Fatalf("Hub task status after a failed child script = %q, want blocked", task.Status)
	}
	hub.command("sync", "-url", hub.url, "-project", "demo", "-change", "mongo-proof", "-file", hub.checklist)
	if text, err := os.ReadFile(hub.checklist); err != nil || string(text) != mongoWorkbenchChecklist {
		t.Fatalf("failed nested LOOP changed the original checklist: %v", err)
	}
}

func assertScyllaFamilyCleanupWitness(t *testing.T, runnerWorkspace, rootID, runnerID string) {
	t.Helper()
	runDir := filepath.Join(runnerWorkspace, "runs", rootID)
	if _, err := os.Lstat(runDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("real Runner did not remove the original workspace: %v", err)
	}
	witnesses, err := os.ReadDir(filepath.Join(runnerWorkspace, ".mantis-native-cleanup"))
	if err != nil || len(witnesses) != 1 {
		t.Fatalf("expected one durable Runner cleanup witness directory: %v, %v", witnesses, err)
	}
	var witness struct {
		Scope struct {
			Runner, Task, Run, Workspace, Identity string
			Generation                             int
		}
	}
	data, err := os.ReadFile(filepath.Join(runnerWorkspace, ".mantis-native-cleanup", witnesses[0].Name(), "witness.json"))
	if err != nil || json.Unmarshal(data, &witness) != nil || witness.Scope.Run != rootID || witness.Scope.Runner != runnerID ||
		witness.Scope.Task != witnesses[0].Name() || witness.Scope.Workspace != "runs/"+rootID || witness.Scope.Generation <= 0 ||
		!domain.ValidRunnerWorkspaceIdentity(witness.Scope.Identity) {
		t.Fatalf("cleanup witness is missing or scoped to another Run or Runner: %v", err)
	}
}

func installScyllaFamilyFixtureCatalog(t *testing.T, ctx context.Context, session *gocql.Session, keyspace, binary string, env []string) {
	t.Helper()
	for _, upgrade := range []func(context.Context, *gocql.Session, string) (executionstorage.Audit, error){
		scylladb.ApplyBusinessDomainCatalog, scylladb.ApplyBusinessDomainAssignmentCatalog, scylladb.ApplyBusinessReportProjectCatalog, scylladb.ApplyBusinessReportIssueCatalog,
		scylladb.ApplyInsightSourcesCatalog, scylladb.ApplyInsightExecutionWriteCatalog, scylladb.ApplyInsightSourceHistoryCatalog, scylladb.ApplyInsightProjectHistoryCatalog,
		scylladb.ApplyInsightManagementCatalog, scylladb.ApplyNativeMRObservationsCatalog, scylladb.ApplyNativeMRDiscoveryCatalog, scylladb.ApplyBusinessReportRunCatalog, scylladb.ApplyNativeMRTrackerCatalog,
	} {
		if _, err := upgrade(ctx, session, keyspace); err != nil {
			t.Fatal(err)
		}
	}
	for _, action := range []string{"upgrade-scylladb-run-family", "status"} {
		command := exec.CommandContext(ctx, binary, "-db-driver=scylladb", "-db-action="+action)
		command.Env = env
		output, err := command.Output()
		var audit executionstorage.Audit
		if err != nil {
			var failure *exec.ExitError
			if errors.As(err, &failure) {
				t.Fatalf("family schema %s failed: %v\n%s", action, err, failure.Stderr)
			}
			t.Fatalf("family schema %s failed: %v", action, err)
		}
		if err := json.Unmarshal(output, &audit); err != nil || audit.Version != 42 || audit.TargetVersion != 42 || len(audit.Pending) != 0 {
			t.Fatalf("family schema %s did not report audited v42: %s, %v", action, output, err)
		}
	}
}

func scyllaFamilyRunnerStarter(t *testing.T, binary, base, dir, workspace string) func(string, string) mongoFixtureProcess {
	t.Helper()
	bin := filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	sandbox := "bwrap"
	if runtime.GOOS == "darwin" {
		sandbox = "sandbox-exec"
	}
	for _, name := range []string{"sh", "id", "dirname", sandbox} {
		path, err := exec.LookPath(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(path, filepath.Join(bin, name)); err != nil {
			t.Fatal(err)
		}
	}
	return func(process, binding string) mongoFixtureProcess {
		return startMongoFixtureProcess(t, dir, process, binary,
			executionBinaryTestEnv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN="+binding, "PATH="+bin),
			"-server", base, "-name", "family-runner-fixture", "-state", filepath.Join(dir, "runner.json"),
			"-workspace", workspace, "-heartbeat", "1s", "-long-poll", "2s", "-auto-update=false")
	}
}

func scyllaFamilyFixtureRunnerID(t *testing.T, dir string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "runner.json"))
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	var state struct{ RunnerID string }
	if err := json.Unmarshal(data, &state); err != nil {
		t.Fatal(err)
	}
	return state.RunnerID
}
