// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore/scylladb"
)

func TestScyllaExecutionBinaryDispatchesAndApprovesOriginalIssueTask(t *testing.T) {
	executionBin := os.Getenv("MANTIS_EXECUTION_BIN")
	if executionBin == "" {
		t.Skip("provide built MANTIS_EXECUTION_BIN")
	}
	runnerBin := scyllaNativeRunnerBinary(t)
	_, writer, _, keyspace := newScyllaHTTPFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	t.Cleanup(cancel)
	root := t.TempDir()
	env := scyllaBinaryEnv(keyspace, "AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_ALLOW_SIGNUP=true")
	startAPI := func(name string) string {
		t.Helper()
		process := startMongoFixtureProcess(t, root, name, executionBin, env,
			"-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0")
		base := executionProcessURL(t, ctx, process)
		var health struct{ Role string }
		mongoExecutionHTTPCall(t, ctx)(base, http.MethodGet, "/api/health", nil, nil, http.StatusOK, &health)
		if health.Role != "api" {
			t.Fatalf("expected an API-only process, got role %q", health.Role)
		}
		return base
	}
	base, peer := startAPI("scylla-issue-api"), startAPI("scylla-issue-peer")
	call := mongoExecutionHTTPCall(t, ctx)
	register := func(login string) (*http.Cookie, int64) {
		t.Helper()
		var result struct{ User domain.User }
		session := call(base, http.MethodPost, "/api/auth/register",
			map[string]string{"login": login, "password": "scylla-issue-fixture-passphrase"}, nil, http.StatusOK, &result)
		if session == nil || result.User.ID <= 0 {
			t.Fatalf("registration did not issue a session for %s", login)
		}
		return session, result.User.ID
	}
	owner, ownerID := register("scylla-issue-owner")
	member, memberID := register("scylla-issue-member")
	viewer, viewerID := register("scylla-issue-viewer")
	outsider, outsiderID := register("scylla-issue-outsider")
	const projectID, workflowID, sandboxID = "scylla-issue-dispatch", "scylla-issue-flow", "scylla-issue-native"
	call(base, http.MethodPut, "/api/projects", domain.Project{ID: projectID, Name: "Native Issue dispatch", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: memberID, Role: domain.ProjectRoleMember}, {UserID: viewerID, Role: domain.ProjectRoleViewer}},
	}, owner, http.StatusOK, nil)
	call(base, http.MethodPut, "/api/projects", domain.Project{ID: "scylla-issue-other-project", Name: "Other project", OwnerID: outsiderID},
		outsider, http.StatusOK, nil)
	var capabilities struct {
		IssueDispatchEnabled bool
		IssueClosureEnabled  bool
		IssueDeletionEnabled bool
	}
	call(peer, http.MethodGet, "/api/auth/current", nil, member, http.StatusOK, &capabilities)
	if !capabilities.IssueDispatchEnabled || !capabilities.IssueClosureEnabled || !capabilities.IssueDeletionEnabled {
		t.Fatalf("unexpected native Issue capabilities: %+v", capabilities)
	}
	call(base, http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, Name: "Issue native sandbox",
		ProjectID: projectID, Driver: domain.SandboxDriverNative}, owner, http.StatusOK, nil)
	const proof, proofFile = "Mantis native Runner dispatched from Scylla Issue", "issue-proof.txt"
	call(base, http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: workflowID, Name: "Native Issue workflow",
		ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{
			{ID: "proof", Name: "Proof", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1,
				Script:          "printf '%s\\n' '" + proof + "'; printf '%s' '" + proof + "' > " + proofFile,
				ArtifactOutputs: []domain.ArtifactContract{{Name: "issue-proof", Path: proofFile, Required: true}}},
			{ID: "gate", Name: "Review the Issue dispatch", Type: "approval"},
		},
		Edges: []domain.WorkflowEdge{{ID: "proof-gate", Source: "proof", Target: "gate", When: "success"}},
	}, owner, http.StatusOK, nil)
	call(base, http.MethodPost, "/api/workflows/"+workflowID+"/publish", nil, owner, http.StatusOK, nil)
	var binding struct{ Code string }
	call(base, http.MethodPost, "/api/runners/bind-codes", map[string]string{}, owner, http.StatusOK, &binding)
	if binding.Code == "" {
		t.Fatal("Scylla API did not issue a Runner binding code")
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
	runnerTasks, err := scylladb.OpenRunnerTasksRepo(ctx, writer, keyspace, runners)
	if err != nil {
		t.Fatal(err)
	}
	runner, runnerID := startBoundScyllaNativeRunner(t, ctx, runnerBin, base, binding.Code, runners, ownerID)
	call(base, http.MethodPut, "/api/runners/"+runnerID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
	var issue domain.Issue
	const title, description = "Dispatch the original Scylla requirement", "Keep its approval and Runner evidence."
	call(base, http.MethodPost, "/api/issues", domain.Issue{ProjectID: projectID, Title: title, Description: description,
		Status: "todo", WorkflowID: workflowID, AssigneeUserID: ownerID}, member, http.StatusOK, &issue)
	if issue.ID == "" || issue.WorkflowID != workflowID || issue.LatestTaskID != "" || issue.AssigneeUserID != ownerID {
		t.Fatalf("API did not create the unstarted Issue with its assigned workflow and principal: %+v", issue)
	}
	issuePath := "/api/issues/" + url.PathEscape(issue.ID)
	dispatchPath := issuePath + "/dispatch"
	const dispatchKey = "native-issue-binary-original"
	request := map[string]string{"workflowId": workflowID, "runnerId": runnerID, "dispatchKey": dispatchKey}
	call(base, http.MethodPost, dispatchPath, request, nil, http.StatusUnauthorized, nil)
	call(peer, http.MethodPost, dispatchPath, request, viewer, http.StatusForbidden, nil)
	call(peer, http.MethodPost, dispatchPath, request, outsider, http.StatusForbidden, nil)
	call(peer, http.MethodGet, issuePath+"/runs", nil, outsider, http.StatusForbidden, nil)
	if !t.Run("preflight_rejections_preserve_key", func(t *testing.T) {
		call := mongoExecutionHTTPCall(t, ctx)
		var before struct{ Issue issueDeletionView }
		call(peer, http.MethodGet, issuePath, nil, viewer, http.StatusOK, &before)
		const draftID = "scylla-issue-unpublished"
		call(base, http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: draftID, Name: "Unpublished Issue workflow",
			ProjectID: projectID, SandboxProfileID: sandboxID,
			Nodes: []domain.WorkflowNode{{ID: "gate", Name: "Approval", Type: "approval"}},
		}, owner, http.StatusOK, nil)
		for _, rejection := range []struct {
			path, workflow, runner string
			rerun                  bool
			status                 int
			code                   string
		}{
			{dispatchPath, workflowID, "", false, http.StatusBadRequest, ""},
			{"/api/issues/absent-native-issue/dispatch", workflowID, runnerID, false, http.StatusNotFound, ""},
			{dispatchPath, "absent-native-workflow", runnerID, false, http.StatusBadRequest, ""},
			{dispatchPath, workflowID, "absent-native-runner", false, http.StatusForbidden, "runner_denied"},
			{dispatchPath, draftID, runnerID, false, http.StatusConflict, "workflow_unpublished"},
			{dispatchPath, workflowID, runnerID, true, http.StatusConflict, "issue_dispatch_conflict"},
		} {
			var response struct{ Code string }
			call(peer, http.MethodPost, rejection.path, map[string]any{"workflowId": rejection.workflow,
				"runnerId": rejection.runner, "dispatchKey": dispatchKey, "rerun": rejection.rerun}, member, rejection.status, &response)
			if response.Code != rejection.code {
				t.Fatalf("dispatch preflight for %s with workflow %s and Runner %s returned code %q, want %q",
					rejection.path, rejection.workflow, rejection.runner, response.Code, rejection.code)
			}
		}
		var current struct{ Issue issueDeletionView }
		call(peer, http.MethodGet, issuePath, nil, viewer, http.StatusOK, &current)
		if current.Issue.LatestTaskID != "" || current.Issue.Status != "todo" || !reflect.DeepEqual(current.Issue.Operations, before.Issue.Operations) {
			t.Fatalf("rejected preflight changed the original Issue: %+v", current.Issue)
		}
	}) {
		t.FailNow()
	}
	var listed []domain.Run
	call(peer, http.MethodGet, issuePath+"/runs", nil, viewer, http.StatusOK, &listed)
	if len(listed) != 0 {
		t.Fatalf("denied dispatch left %d visible Run records", len(listed))
	}

	// Both API processes compete on the same key before any Worker is available.
	var receipts [2]domain.Task
	if !t.Run("concurrent_same_key", func(t *testing.T) {
		for i, api := range []struct{ name, base string }{{"source", base}, {"peer", peer}} {
			t.Run(api.name, func(t *testing.T) {
				t.Parallel()
				mongoExecutionHTTPCall(t, ctx)(api.base, http.MethodPost, dispatchPath, request, member, http.StatusCreated, &receipts[i])
			})
		}
	}) {
		t.FailNow()
	}
	original := receipts[0]
	if original.ID == "" || original.RunID == "" || original.IssueID != issue.ID || original.WorkflowID != workflowID ||
		original.DispatchMode != "primary" || original.TriggerOrigin != "manual" || original.Status != "queued" {
		t.Fatalf("dispatch did not acknowledge the original queued Issue Task and Run: %+v", original)
	}
	if !reflect.DeepEqual(receipts[1], original) {
		t.Fatalf("concurrent same-key request changed the Task acknowledgement: %+v != %+v", receipts[1], original)
	}
	assertReplay := func() {
		t.Helper()
		var replay domain.Task
		call(peer, http.MethodPost, dispatchPath, request, member, http.StatusCreated, &replay)
		if !reflect.DeepEqual(replay, original) {
			t.Fatalf("peer replay changed the original Task acknowledgement: %+v != %+v", replay, original)
		}
	}
	assertReplay()
	call(peer, http.MethodPost, dispatchPath, request, viewer, http.StatusForbidden, nil)
	call(peer, http.MethodPost, dispatchPath, request, outsider, http.StatusForbidden, nil)
	var conflict struct{ Code string }
	call(peer, http.MethodPost, dispatchPath, map[string]any{"workflowId": workflowID, "runnerId": runnerID,
		"dispatchKey": dispatchKey, "rerun": true}, member, http.StatusConflict, &conflict)
	if conflict.Code != "dispatch_conflict" {
		t.Fatalf("same-key changed input returned conflict code %q", conflict.Code)
	}
	call(peer, http.MethodPost, dispatchPath, map[string]string{"workflowId": workflowID, "runnerId": runnerID,
		"dispatchKey": "native-issue-binary-other-primary"}, member, http.StatusConflict, nil)
	assertListedRun := func() {
		t.Helper()
		var found []domain.Run
		call(peer, http.MethodGet, issuePath+"/runs", nil, viewer, http.StatusOK, &found)
		if len(found) != 1 || found[0].ID != original.RunID || found[0].WorkflowID != workflowID {
			t.Fatalf("viewer expected a single original Run %s in the Issue projection, got %+v", original.RunID, found)
		}
	}
	readIssue := func() issueDeletionView {
		t.Helper()
		var result struct{ Issue issueDeletionView }
		call(peer, http.MethodGet, issuePath, nil, viewer, http.StatusOK, &result)
		return result.Issue
	}
	assertListedRun()
	startWorker := func(name string) mongoFixtureProcess {
		t.Helper()
		worker := startMongoFixtureProcess(t, root, name, executionBin, env,
			"-db-driver=scylladb", "-role=worker", "-worker-concurrency=1", "-addr=127.0.0.1:0")
		awaitMongoWorkbench(t, ctx, name+" readiness", func() bool {
			worker.requireRunning(t)
			return strings.Contains(worker.logs(), "ScyllaDB execution Worker ready")
		})
		return worker
	}
	worker := startWorker("scylla-issue-worker")
	runPath := "/api/runs/" + url.PathEscape(original.RunID)
	var run domain.Run
	awaitMongoWorkbench(t, ctx, "the native Issue Runner to reach its approval gate", func() bool {
		worker.requireRunning(t)
		runner.requireRunning(t)
		call(peer, http.MethodGet, runPath, nil, viewer, http.StatusOK, &run)
		if run.Status == "failed" || run.Status == "cancelled" {
			t.Fatalf("Issue Run ended at %s before approval: %+v", run.Status, run.Nodes["proof"])
		}
		return run.Status == "waiting" && run.Nodes["gate"] != nil && run.Nodes["gate"].Status == "waiting_approval"
	})
	proofNode, gate, target := run.Nodes["proof"], run.Nodes["gate"], run.ExecutionContext
	if run.ID != original.RunID || run.WorkflowID != workflowID || target.ProjectID != projectID || target.IssueID != issue.ID ||
		target.TaskID != original.ID || target.ResponsibleUserID != ownerID || target.ExecutionRunnerID != runnerID ||
		!strings.HasPrefix(run.Input, title+"\n\n"+description) || proofNode == nil || proofNode.Status != "succeeded" ||
		proofNode.Attempt != 1 || !strings.Contains(proofNode.Output, proof) {
		t.Fatal("waiting Run did not preserve the Issue, Task, execution principal and real Runner script output")
	}
	var artifactID string
	for _, artifact := range run.Artifacts {
		if artifact.NodeID == "proof" && artifact.Name == "issue-proof" {
			artifactID = artifact.ID
			break
		}
	}
	if artifactID == "" {
		t.Fatal("waiting Run omitted the artifact written by the native Runner")
	}
	var artifactText string
	call(peer, http.MethodGet, runPath+"/artifacts/"+url.PathEscape(artifactID), nil, viewer, http.StatusOK, &artifactText)
	if artifactText != proof {
		t.Fatalf("native Runner artifact contained %q, want %q", artifactText, proof)
	}
	attemptID, err := scylladb.FixedNativeScriptTaskID(original.RunID, proofNode.NodeID, proofNode.Attempt)
	if err != nil {
		t.Fatal(err)
	}
	attempt, found := runnerTasks.RunnerTask(attemptID)
	if !found || attempt.RunnerID != runnerID || attempt.Attempt != 1 || attempt.StartedAt == nil || attempt.Status != domain.RunnerTaskSuccess {
		t.Fatal("ScyllaDB did not persist the assigned native Runner's original successful attempt")
	}
	awaitMongoWorkbench(t, ctx, "the running Issue Task projection", func() bool {
		current := readIssue()
		return current.LatestTaskID == original.ID && current.Status == "in_progress" && !current.ClosureAllowed
	})
	call(peer, http.MethodPost, issuePath+"/close", nil, member, http.StatusConflict, nil)
	worker.stop()
	const approvalNote = "Reviewed the original Issue Runner artifact"
	decision := domain.HumanDecision{NodeID: gate.NodeID, Context: approvalNote,
		Expected: &domain.NodeDecisionExpectation{Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount}}
	call(peer, http.MethodPost, runPath+"/approve", decision, viewer, http.StatusForbidden, nil)
	call(peer, http.MethodPost, runPath+"/approve", decision, member, http.StatusOK, nil)
	call(base, http.MethodPost, runPath+"/approve", decision, member, http.StatusConflict, nil)
	call(base, http.MethodGet, runPath, nil, viewer, http.StatusOK, &run)
	if approved := run.Nodes["gate"]; run.Status != "succeeded" || approved == nil || approved.Approval == nil ||
		approved.Approval.UserID != memberID || run.ExecutionContext.ExecutionRunnerID != runnerID {
		t.Fatal("authenticated approval did not settle the original native Runner's gate")
	}
	if current := readIssue(); current.LatestTaskID != original.ID || current.Status != "in_progress" {
		t.Fatalf("API changed the Issue progress before a Worker reconciled its terminal Run: %+v", current)
	}
	successor := startWorker("scylla-issue-worker-successor")
	var current issueDeletionView
	awaitMongoWorkbench(t, ctx, "the replacement Worker to project the original Task into Issue review", func() bool {
		successor.requireRunning(t)
		runner.requireRunning(t)
		current = readIssue()
		return current.LatestTaskID == original.ID && current.Status == "in_review" && current.ClosureAllowed
	})
	assertReplay()
	assertListedRun()
	dispatches := 0
	for _, operation := range current.Operations {
		if operation.Action == "dispatch" {
			dispatches++
			if operation.ActorUserID != memberID || operation.At.IsZero() {
				t.Fatalf("dispatch timeline omitted its authenticated author or time: %+v", operation)
			}
		}
	}
	if dispatches != 1 {
		t.Fatalf("Issue timeline has %d dispatch entries after concurrent requests and peer replay, want one", dispatches)
	}
	settled, found := runnerTasks.RunnerTask(attemptID)
	if !found || settled.Status != attempt.Status || settled.Attempt != attempt.Attempt || settled.StartedAt == nil || !settled.StartedAt.Equal(*attempt.StartedAt) {
		t.Fatal("Worker recovery changed the original Runner attempt")
	}
	t.Logf("two Scylla API processes returned the same Task %s and Run %s for Issue %s; native Runner %s reached approval and a replacement Worker projected in_review",
		original.ID, original.RunID, issue.ID, runnerID)
}
