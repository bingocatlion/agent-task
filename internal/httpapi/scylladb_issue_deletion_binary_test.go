// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBinaryDeletesOnlyVerifiedOriginalIssueHistory(t *testing.T) {
	executionBin := os.Getenv("MANTIS_EXECUTION_BIN")
	if executionBin == "" {
		t.Skip("provide built MANTIS_EXECUTION_BIN")
	}
	runnerBin := scyllaNativeRunnerBinary(t)
	_, writer, reader, keyspace := newScyllaHTTPFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	t.Cleanup(cancel)
	root := t.TempDir()
	env := scyllaBinaryEnv(keyspace, "AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_ALLOW_SIGNUP=true")
	call := mongoExecutionHTTPCall(t, ctx)
	catalog, err := scylladb.AuditCatalog(ctx, writer, keyspace)
	if err != nil || catalog.Version != catalog.TargetVersion || len(catalog.History) < 19 || catalog.History[18].Version != 19 {
		t.Fatalf("fixture does not include the applied Issue deletion catalog: %+v %v", catalog, err)
	}
	schema := fmt.Sprintf("schema_version=%d keyspace=%s", catalog.Version, keyspace)
	startAPI := func(name string) string {
		t.Helper()
		api := startMongoFixtureProcess(t, root, name, executionBin, env,
			"-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0")
		base := executionProcessURL(t, ctx, api)
		var health struct{ Role string }
		call(base, http.MethodGet, "/api/health", nil, nil, http.StatusOK, &health)
		if health.Role != "api" || !strings.Contains(api.logs(), "ScyllaDB execution API ready "+schema) {
			t.Fatalf("%s did not become ready with the current schema as an API-only process:\n%s", name, api.logs())
		}
		return base
	}
	startWorker := func(name string) mongoFixtureProcess {
		t.Helper()
		worker := startMongoFixtureProcess(t, root, name, executionBin, env,
			"-db-driver=scylladb", "-role=worker", "-worker-concurrency=1", "-addr=127.0.0.1:0")
		awaitMongoWorkbench(t, ctx, name+" readiness with the current schema", func() bool {
			worker.requireRunning(t)
			logs := worker.logs()
			return strings.Contains(logs, "ScyllaDB execution Worker ready") && strings.Contains(logs, schema)
		})
		return worker
	}
	primary, peer := startAPI("scylla-deletion-api"), startAPI("scylla-deletion-peer")
	register := func(login string) (*http.Cookie, int64) {
		t.Helper()
		var result struct{ User domain.User }
		session := call(primary, http.MethodPost, "/api/auth/register",
			map[string]string{"login": login, "password": "scylla-issue-deletion-fixture-passphrase"}, nil, http.StatusOK, &result)
		if session == nil || result.User.ID <= 0 {
			t.Fatalf("registration did not issue a session for %s", login)
		}
		return session, result.User.ID
	}
	owner, ownerID := register("scylla-deletion-owner")
	member, memberID := register("scylla-deletion-member")
	viewer, viewerID := register("scylla-deletion-viewer")
	outsider, outsiderID := register("scylla-deletion-outsider")
	const projectID, workflowID, sandboxID = "scylla-deletion-project", "scylla-deletion-flow", "scylla-deletion-native"
	call(primary, http.MethodPut, "/api/projects", domain.Project{ID: projectID, Name: "Native Issue deletion", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: memberID, Role: domain.ProjectRoleMember}, {UserID: viewerID, Role: domain.ProjectRoleViewer}},
	}, owner, http.StatusOK, nil)
	call(primary, http.MethodPut, "/api/projects", domain.Project{ID: "scylla-deletion-other-project", Name: "Other project", OwnerID: outsiderID},
		outsider, http.StatusOK, nil)
	for _, api := range []string{primary, peer} {
		var capabilities struct {
			IssueDispatchEnabled bool
			IssueClosureEnabled  bool
			IssueDeletionEnabled bool
		}
		call(api, http.MethodGet, "/api/auth/current", nil, member, http.StatusOK, &capabilities)
		if !capabilities.IssueDispatchEnabled || !capabilities.IssueClosureEnabled || !capabilities.IssueDeletionEnabled {
			t.Fatalf("API %s returned unexpected Issue capabilities: %+v", api, capabilities)
		}
	}
	call(primary, http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: sandboxID, Name: "Deletion native sandbox",
		ProjectID: projectID, Driver: domain.SandboxDriverNative}, owner, http.StatusOK, nil)
	const proof, proofFile = "Original native Runner output for Issue deletion", "deletion-proof.txt"
	call(primary, http.MethodPut, "/api/workflows", domain.WorkflowDefinition{ID: workflowID, Name: "Native deletion proof",
		ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{
			{ID: "proof", Name: "Proof", Type: "script", ScriptLanguage: "shell", MaxAttempts: 1,
				Script:          "printf '%s\\n' '" + proof + "'; printf '%s' '" + proof + "' > " + proofFile,
				ArtifactOutputs: []domain.ArtifactContract{{Name: "deletion-proof", Path: proofFile, Required: true}}},
			{ID: "gate", Name: "Review the Runner output", Type: "approval"},
		},
		Edges: []domain.WorkflowEdge{{ID: "proof-gate", Source: "proof", Target: "gate", When: "success"}},
	}, owner, http.StatusOK, nil)
	call(primary, http.MethodPost, "/api/workflows/"+workflowID+"/publish", nil, owner, http.StatusOK, nil)
	var binding struct{ Code string }
	call(primary, http.MethodPost, "/api/runners/bind-codes", map[string]string{}, owner, http.StatusOK, &binding)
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
	runs, err := scylladb.OpenRunsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := scylladb.OpenFixedAdmissionQueue(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runner, runnerID := startBoundScyllaNativeRunner(t, ctx, runnerBin, primary, binding.Code, runners, ownerID)
	call(primary, http.MethodPut, "/api/runners/"+url.PathEscape(runnerID)+"/shared-projects",
		map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
	createIssue := func(title string) string {
		t.Helper()
		var issue domain.Issue
		call(primary, http.MethodPost, "/api/issues", domain.Issue{ProjectID: projectID, Title: title, Status: "todo",
			WorkflowID: workflowID, AssigneeUserID: ownerID}, member, http.StatusOK, &issue)
		if issue.ID == "" || issue.ProjectID != projectID || issue.WorkflowID != workflowID || issue.LatestTaskID != "" {
			t.Fatalf("API did not create the intended unstarted Issue: %+v", issue)
		}
		return issue.ID
	}
	dispatch := func(api, issueID, key string) domain.Task {
		t.Helper()
		var task domain.Task
		call(api, http.MethodPost, "/api/issues/"+url.PathEscape(issueID)+"/dispatch",
			map[string]string{"workflowId": workflowID, "runnerId": runnerID, "dispatchKey": key}, member, http.StatusCreated, &task)
		if task.ID == "" || task.RunID == "" || task.IssueID != issueID || task.WorkflowID != workflowID || task.DispatchMode != "primary" ||
			task.TriggerOrigin != "manual" || task.Status != "queued" {
			t.Fatalf("API did not acknowledge the native Issue dispatch: %+v", task)
		}
		return task
	}
	readIssue := func(api, path string) issueDeletionView {
		t.Helper()
		var body struct{ Issue issueDeletionView }
		call(api, http.MethodGet, path, nil, viewer, http.StatusOK, &body)
		return body.Issue
	}
	readTicket := func(runID string) scylladb.FixedAdmissionTicket {
		t.Helper()
		ticket, found, err := queue.ReadTicket(ctx, runnerID, runID)
		if err != nil || !found {
			t.Fatalf("could not read original Runner ticket for %s: found=%t error=%v", runID, found, err)
		}
		return ticket
	}
	issueID := createIssue("Delete the original native execution history")
	issuePath := "/api/issues/" + url.PathEscape(issueID)
	forcePath := issuePath + "?force=true"
	const key = "native-issue-deletion-original"
	original := dispatch(peer, issueID, key)
	runPath := "/api/runs/" + url.PathEscape(original.RunID)
	queued := readTicket(original.RunID)
	if queued.State != scylladb.FixedAdmissionQueued || queued.Version != 1 {
		t.Fatalf("original Run was never queued before the Worker started: %+v", queued)
	}
	var receipt struct {
		Intent issuestore.DispatchIntent
		Task   domain.Task
		State  string
	}
	published, publishOp := readScyllaBinaryIssueDispatchReceipt(t, ctx, writer, keyspace, issueID, key)
	if err := json.Unmarshal(published, &receipt); err != nil || receipt.State != "published" ||
		receipt.Intent.IssueID != issueID || receipt.Intent.ProjectID != projectID || receipt.Intent.Key != key ||
		receipt.Intent.ActorID != memberID || receipt.Intent.Fingerprint == "" || !reflect.DeepEqual(publicTask(receipt.Task), original) {
		t.Fatalf("dispatch acknowledgement has no matching canonical receipt: task=%s error=%v", original.ID, err)
	}
	var issueRuns []domain.Run
	call(primary, http.MethodGet, issuePath+"/runs", nil, viewer, http.StatusOK, &issueRuns)
	if len(issueRuns) != 1 || issueRuns[0].ID != original.RunID {
		t.Fatalf("the other API did not expose the original Issue Run: %+v", issueRuns)
	}

	firstWorker := startWorker("scylla-deletion-worker")
	awaitApproval := func(worker mongoFixtureProcess, api, path string) domain.Run {
		t.Helper()
		var run domain.Run
		awaitMongoWorkbench(t, ctx, "native script result at the approval gate for "+path, func() bool {
			worker.requireRunning(t)
			runner.requireRunning(t)
			call(api, http.MethodGet, path, nil, viewer, http.StatusOK, &run)
			if domain.TerminalRunStatus(run.Status) {
				t.Fatalf("Run %s reached %s before approval: %+v", run.ID, run.Status, run.Nodes["proof"])
			}
			return run.Status == "waiting" && run.Nodes["gate"] != nil && run.Nodes["gate"].Status == "waiting_approval"
		})
		return run
	}
	waiting := awaitApproval(firstWorker, primary, runPath)
	proofNode, gate := waiting.Nodes["proof"], waiting.Nodes["gate"]
	if waiting.ID != original.RunID || waiting.ExecutionContext.TaskID != original.ID || waiting.ExecutionContext.IssueID != issueID ||
		waiting.ExecutionContext.ExecutionRunnerID != runnerID || proofNode == nil || proofNode.Status != "succeeded" ||
		proofNode.Attempt != 1 || !strings.Contains(proofNode.Output, proof) {
		t.Fatal("approval gate did not preserve the original Task and the actual Runner's one script attempt")
	}
	artifactIndex := slices.IndexFunc(waiting.Artifacts, func(a domain.Artifact) bool {
		return a.NodeID == "proof" && a.Name == "deletion-proof" && a.ID != ""
	})
	if artifactIndex < 0 {
		t.Fatal("native script did not publish its required artifact")
	}
	artifactPath := runPath + "/artifacts/" + url.PathEscape(waiting.Artifacts[artifactIndex].ID)
	var artifact string
	call(peer, http.MethodGet, artifactPath, nil, viewer, http.StatusOK, &artifact)
	if artifact != proof {
		t.Fatalf("native script artifact was %q, want %q", artifact, proof)
	}
	held := readTicket(original.RunID)
	if held.State != scylladb.FixedAdmissionHeld || held.Sequence != queued.Sequence || held.Epoch != queued.Epoch ||
		held.Version != queued.Version+1 || held.OperationID == queued.OperationID {
		t.Fatalf("Worker did not promote the original Runner ticket: queued=%+v held=%+v", queued, held)
	}
	assertBusy := func(api string) {
		t.Helper()
		var response struct{ Code string }
		call(api, http.MethodDelete, forcePath, nil, member, http.StatusConflict, &response)
		if response.Code != "issue_delete_busy" {
			t.Fatalf("forced deletion of a Run with a held workspace returned %q", response.Code)
		}
		if current := readIssue(api, issuePath); current.LatestTaskID != original.ID || current.DeletionAllowed || current.DeletionPending {
			t.Fatalf("busy deletion changed the original Issue projection: %+v", current)
		}
	}
	assertBusy(peer)
	firstWorker.stop()
	decision := domain.HumanDecision{NodeID: gate.NodeID, Context: "Verified the original Runner output",
		Expected: &domain.NodeDecisionExpectation{Status: gate.Status, Attempt: gate.Attempt, ReworkCount: gate.ReworkCount}}
	call(peer, http.MethodPost, runPath+"/approve", decision, member, http.StatusOK, nil)
	var terminal domain.Run
	call(primary, http.MethodGet, runPath, nil, viewer, http.StatusOK, &terminal)
	if approved := terminal.Nodes["gate"]; terminal.Status != "succeeded" || approved == nil || approved.Approval == nil ||
		approved.Approval.UserID != memberID || !terminal.WorkspaceCleanedAt.IsZero() || readTicket(original.RunID) != held {
		t.Fatal("approval did not leave the original terminal Run on its held ticket while the Worker was stopped")
	}
	workspaceRoot := filepath.Join(filepath.Dir(runner.logPath), "workspace", "runs", original.RunID)
	if body, err := os.ReadFile(filepath.Join(workspaceRoot, "workspace", proofFile)); err != nil || string(body) != proof {
		t.Fatalf("original Runner workspace was missing before cleanup: %q (%v)", body, err)
	}
	assertBusy(primary)

	successor := startWorker("scylla-deletion-successor")
	var settled scylladb.FixedRunAdmission
	awaitMongoWorkbench(t, ctx, "replacement Worker cleanup, ticket release and Issue review", func() bool {
		successor.requireRunning(t)
		runner.requireRunning(t)
		var found bool
		settled, found, err = runs.ReadFixedRunAdmission(ctx, original.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if !found || settled.State != scylladb.FixedAdmissionReleased {
			return false
		}
		issue := readIssue(peer, issuePath)
		return issue.Status == "in_review" && issue.LatestTaskID == original.ID && issue.DeletionAllowed && issue.DeletionRequiresForce
	})
	released := readTicket(original.RunID)
	if settled.Run.Status != "succeeded" || settled.Run.WorkspaceCleanedAt.IsZero() || released != settled.Ticket ||
		released.State != scylladb.FixedAdmissionReleased || released.Sequence != held.Sequence || released.Epoch != held.Epoch ||
		released.Version != held.Version+1 || released.OperationID == held.OperationID {
		t.Fatalf("cleanup did not release exactly the held ticket: held=%+v queue=%+v run=%+v", held, released, settled.Ticket)
	}
	if _, err := os.Stat(workspaceRoot); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("original workspace root remained after the Runner's cleanup receipt: %v", err)
	}
	attemptID, err := scylladb.FixedNativeScriptTaskID(original.RunID, proofNode.NodeID, proofNode.Attempt)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := scyllaBinaryIssueRunnerTasks(t, runnerTasks, original.RunID)
	script, found := snapshot[attemptID]
	if !found || script.RunnerID != runnerID || script.Status != domain.RunnerTaskSuccess || script.Attempt != 1 ||
		script.StartedAt == nil || script.Outputs == nil || !domain.ValidRunnerWorkspaceIdentity(script.Outputs.WorkspaceIdentity) {
		t.Fatalf("original script receipt lacks its Runner attempt and workspace identity: %+v", script)
	}
	var cleanup domain.RunnerTask
	for _, task := range snapshot {
		if task.Action == domain.RunnerTaskActionCleanupRun {
			cleanup = task
		}
	}
	if len(snapshot) != 2 || cleanup.RunnerID != runnerID || cleanup.Status != domain.RunnerTaskSuccess || cleanup.Attempt != 1 ||
		cleanup.CompletedAt == nil || !cleanup.CompletedAt.Equal(settled.Run.WorkspaceCleanedAt) ||
		cleanup.ExpectedWorkspaceIdentity != script.Outputs.WorkspaceIdentity {
		t.Fatalf("Runner did not confirm cleanup of its original script workspace: tasks=%d cleanup=%+v", len(snapshot), cleanup)
	}

	otherID := createIssue("Keep the unrelated Issue and its native execution")
	otherPath := "/api/issues/" + url.PathEscape(otherID)
	const otherKey = "native-issue-deletion-unrelated"
	other := dispatch(primary, otherID, otherKey)
	otherRunPath := "/api/runs/" + url.PathEscape(other.RunID)
	awaitApproval(successor, peer, otherRunPath)
	projectQuery := "?projectId=" + url.QueryEscape(projectID)
	var visibleRuns []domain.Run
	call(peer, http.MethodGet, "/api/runs"+projectQuery, nil, viewer, http.StatusOK, &visibleRuns)
	if len(visibleRuns) != 2 || !slices.ContainsFunc(visibleRuns, func(run domain.Run) bool { return run.ID == original.RunID }) {
		t.Fatalf("original and unrelated Runs were not both listed before deletion: %+v", visibleRuns)
	}
	assertForceRequired := func(api string) {
		t.Helper()
		var response struct{ DeletionRequiresForce bool }
		call(api, http.MethodDelete, issuePath, nil, member, http.StatusConflict, &response)
		if !response.DeletionRequiresForce {
			t.Fatal("deleting execution history without force did not return deletionRequiresForce")
		}
	}
	assertForceRequired(peer)
	call(primary, http.MethodDelete, forcePath, nil, viewer, http.StatusForbidden, nil)
	call(peer, http.MethodDelete, forcePath, nil, outsider, http.StatusForbidden, nil)
	call(peer, http.MethodGet, artifactPath, nil, viewer, http.StatusOK, nil)
	call(primary, http.MethodDelete, forcePath, nil, member, http.StatusNoContent, nil)
	call(peer, http.MethodDelete, forcePath, nil, member, http.StatusNoContent, nil)
	assertForceRequired(primary)
	for _, api := range []string{primary, peer} {
		for _, path := range []string{issuePath, issuePath + "/runs", runPath, artifactPath} {
			call(api, http.MethodGet, path, nil, viewer, http.StatusNotFound, nil)
		}
	}
	call(peer, http.MethodPost, issuePath+"/dispatch",
		map[string]string{"workflowId": workflowID, "runnerId": runnerID, "dispatchKey": key}, member, http.StatusNotFound, nil)
	var visibleIssues []domain.Issue
	call(peer, http.MethodGet, "/api/issues"+projectQuery, nil, viewer, http.StatusOK, &visibleIssues)
	call(peer, http.MethodGet, "/api/runs"+projectQuery, nil, viewer, http.StatusOK, &visibleRuns)
	if len(visibleIssues) != 1 || visibleIssues[0].ID != otherID || visibleIssues[0].LatestTaskID != other.ID ||
		len(visibleRuns) != 1 || visibleRuns[0].ID != other.RunID || visibleRuns[0].ExecutionContext.TaskID != other.ID {
		t.Fatalf("project queries did not preserve only the unrelated Issue and Run: issues=%+v runs=%+v", visibleIssues, visibleRuns)
	}
	if unrelated := readIssue(primary, otherPath); unrelated.ID != otherID || unrelated.LatestTaskID != other.ID || unrelated.DeletionPending {
		t.Fatalf("deletion changed the unrelated Issue detail: %+v", unrelated)
	}
	if replay := dispatch(peer, otherID, otherKey); !reflect.DeepEqual(replay, other) {
		t.Fatalf("deletion changed the unrelated Issue Task receipt: %+v", replay)
	}
	successor.requireRunning(t)
	runner.requireRunning(t)
	if _, err := runs.RunForDispatch(projectID, receipt.Intent.RunDispatchKey(), receipt.Intent.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
		t.Fatalf("original dispatch key and fingerprint did not resolve to the deleted Run: %v", err)
	}
	retained, found, err := runs.ReadFixedRunAdmission(ctx, original.RunID)
	if err != nil || !found || !reflect.DeepEqual(retained, settled) || readTicket(original.RunID) != released {
		t.Fatalf("repeated deletion changed the original Run graph or settled ticket: found=%t error=%v", found, err)
	}
	if operation, found, err := queue.ReadOperation(ctx, runnerID, released.OperationID); err != nil || !found || operation != released {
		t.Fatalf("original release operation did not survive deletion: found=%t error=%v", found, err)
	}
	if got, op := readScyllaBinaryIssueDispatchReceipt(t, ctx, reader, keyspace, issueID, key); op != publishOp || !bytes.Equal(got, published) {
		t.Fatal("deletion changed the original Issue dispatch receipt and Task metadata")
	}
	if after := scyllaBinaryIssueRunnerTasks(t, runnerTasks, original.RunID); !reflect.DeepEqual(after, snapshot) {
		t.Fatalf("deletion changed the original script or cleanup attempt records: before=%d after=%d", len(snapshot), len(after))
	}
	t.Logf("API/Worker/native Runner at catalog v%d verified Issue %s Task %s Run %s: original script %s, cleanup %s, queue sequence %d epoch %d version %d release %s; peer force replay preserved the evidence and unrelated Run %s",
		catalog.Version, issueID, original.ID, original.RunID, script.ID, cleanup.ID, released.Sequence, released.Epoch, released.Version, released.OperationID, other.RunID)
}

func readScyllaBinaryIssueDispatchReceipt(t *testing.T, ctx context.Context, session *gocql.Session, keyspace, issueID, key string) ([]byte, gocql.UUID) {
	t.Helper()
	// The completed Issue is hidden by the public APIs. Compare its original
	// published authority record directly, including the write operation ID.
	const issueDispatchReceiptKind = 5
	query := `SELECT payload,operation_id FROM "` + keyspace + `".mantis_execution_issues WHERE issue_id=? AND kind=? AND entry_id=?`
	var payload []byte
	var operation gocql.UUID
	if err := session.QueryWithContext(ctx, query, issueID, issueDispatchReceiptKind, key).Consistency(gocql.LocalSerial).
		Scan(&payload, &operation); err != nil || len(payload) == 0 || operation == (gocql.UUID{}) {
		t.Fatalf("read published Issue dispatch receipt: %v", err)
	}
	return payload, operation
}

func scyllaBinaryIssueRunnerTasks(t *testing.T, tasks *scylladb.RunnerTasksRepo, runID string) map[string]domain.RunnerTask {
	t.Helper()
	result := make(map[string]domain.RunnerTask)
	for _, summary := range tasks.RunnerTasks() {
		if summary.RunID != runID {
			continue
		}
		task, found := tasks.RunnerTask(summary.ID)
		if !found {
			t.Fatalf("Runner task %s for %s lost its authority record", summary.ID, runID)
		}
		result[task.ID] = task
	}
	return result
}
