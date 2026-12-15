// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoExecutionBinaryBrowserDispatchesIssue(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") == "" {
		t.Skip("provide MANTIS_EXECUTION_PLAYWRIGHT for the native Runner issue dispatch fixture")
	}
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{separateWorker: true, issueDispatch: true})
}

func TestMongoExecutionBinaryWorkerReconcilesHistoricalIssueTask(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") == "" {
		t.Skip("provide MANTIS_EXECUTION_PLAYWRIGHT for the native Runner issue history fixture")
	}
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{separateWorker: true, issueDispatch: true, reconcileIssueTask: true})
}

type mongoBinaryIssueReceipt struct {
	ID       struct{ Key string } `bson:"_id"`
	Task     domain.Task          `bson:"task"`
	Progress struct {
		Status      string `bson:"status"`
		RunRevision int    `bson:"run_revision"`
	} `bson:"progress"`
}

func verifyMongoBinaryIssueDispatch(t *testing.T, ctx context.Context, db *mongo.Database, apiURL, peerURL string,
	issue domain.Issue, runnerID string, writer, viewer *http.Cookie, writerID int64,
) mongoBinaryIssueReceipt {
	t.Helper()
	browser := exec.CommandContext(ctx, "node", "../../e2e/mantis/mongodb-execution-issue-dispatch.mjs")
	browser.Env = append(os.Environ(), "MANTIS_TEST_EXECUTION_URL="+apiURL,
		"MANTIS_TEST_EXECUTION_ISSUE="+issue.ID, "MANTIS_TEST_EXECUTION_ISSUE_TITLE="+issue.Title,
		"MANTIS_TEST_EXECUTION_PROJECT="+issue.ProjectID, "MANTIS_TEST_EXECUTION_WORKFLOW="+issue.WorkflowID,
		"MANTIS_TEST_EXECUTION_RUNNER="+runnerID, "MANTIS_TEST_EXECUTION_PROOF="+executionBinaryProof,
		"MANTIS_TEST_EXECUTION_WRITER="+writer.Value, "MANTIS_TEST_EXECUTION_VIEWER="+viewer.Value)
	output, err := browser.CombinedOutput()
	clean := strings.NewReplacer(writer.Value, "[redacted]", viewer.Value, "[redacted]").Replace(strings.TrimSpace(string(output)))
	if err != nil {
		t.Fatalf("packaged MongoDB issue dispatch: %v\n%s", err, clean)
	}
	var receipt struct {
		TaskID string `json:"taskId"`
		RunID  string `json:"runId"`
	}
	if err := json.Unmarshal([]byte(clean), &receipt); err != nil || receipt.TaskID == "" || receipt.RunID == "" {
		t.Fatalf("packaged issue dispatch did not return the Task and Run receipt: %v\n%s", err, clean)
	}
	t.Logf("packaged Chromium issue dispatch receipt %s", clean)

	call := mongoExecutionHTTPCall(t, ctx)
	issuePath := "/api/issues/" + issue.ID
	awaitMongoWorkbench(t, ctx, "peer API projecting the approved Issue into review", func() bool {
		var projection struct{ Issue domain.Issue }
		call(peerURL, http.MethodGet, issuePath, nil, viewer, http.StatusOK, &projection)
		return projection.Issue.Status == "in_review" && projection.Issue.LatestTaskID == receipt.TaskID
	})
	runs, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	run, found := runs.RunState(receipt.RunID)
	proof, gate := run.Nodes["proof"], run.Nodes["gate"]
	if !found || run.Status != "succeeded" || gate == nil || gate.Approval == nil || gate.Approval.UserID != writerID ||
		run.WorkflowID != issue.WorkflowID || run.ExecutionContext.ProjectID != issue.ProjectID ||
		run.ExecutionContext.IssueID != issue.ID || run.ExecutionContext.TaskID != receipt.TaskID ||
		run.ExecutionContext.ExecutionRunnerID != runnerID || run.ExecutionContext.ResponsibleUserID != issue.AssigneeUserID ||
		!strings.HasPrefix(run.Input, issue.Title+"\n\n") || proof == nil || proof.Status != "succeeded" ||
		proof.Attempt != 1 || !strings.Contains(proof.Output, executionBinaryProof) {
		t.Fatal("the original Issue, Task, Runner and native script proof were not persisted on the dispatched Run")
	}
	issues, err := executionmongo.OpenIssuesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	updated, found := issues.Issue(issue.ID)
	if !found || updated.Status != "in_review" || updated.LatestTaskID != receipt.TaskID {
		t.Fatal("the approved requirement did not project review for the original Task")
	}
	dispatches := 0
	for _, action := range updated.Operations {
		if action.Action == "dispatch" && action.ActorUserID == writerID {
			dispatches++
		}
	}
	commands := db.Collection("execution_issue_dispatches")
	filter := bson.D{{Key: "_id.issue_id", Value: issue.ID}}
	count, err := commands.CountDocuments(ctx, filter)
	if err != nil || count != 1 || dispatches != 1 {
		t.Fatalf("lost response must leave one durable dispatch and writer audit, got %d and %d: %v", count, dispatches, err)
	}
	var committed mongoBinaryIssueReceipt
	if err := commands.FindOne(ctx, filter).Decode(&committed); err != nil || !runDispatchKeyPattern.MatchString(committed.ID.Key) ||
		committed.Task.ID != receipt.TaskID || committed.Task.RunID != receipt.RunID || committed.Task.Status != "running" ||
		committed.Progress.Status != "completed" || committed.Progress.RunRevision <= 0 || committed.Progress.RunRevision > run.Revision {
		t.Fatal("expected a completed Task projection beside its unchanged running dispatch acknowledgement")
	}
	var replay domain.Task
	call(peerURL, http.MethodPost, issuePath+"/dispatch", map[string]string{"runnerId": runnerID, "dispatchKey": committed.ID.Key},
		writer, http.StatusCreated, &replay)
	if replay.ID != receipt.TaskID || replay.RunID != receipt.RunID || replay.Status != committed.Task.Status || replay.DispatchMode != "primary" {
		t.Fatal("replay after approval changed the immutable Task acknowledgement")
	}
	registry, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	proofTasks := 0
	for _, task := range registry.RunnerTasks() {
		if task.RunID == run.ID && task.NodeID == "proof" {
			proofTasks++
			if task.RunnerID != runnerID || task.Status != domain.RunnerTaskSuccess || task.Attempt != 1 || task.Workspace == "" {
				t.Fatal("the durable script task did not complete once on the chosen native Runner")
			}
		}
	}
	if proofTasks != 1 {
		t.Fatalf("wanted one native Runner script attempt, got %d", proofTasks)
	}
	return committed
}

func verifyMongoBinaryIssueTaskRestart(t *testing.T, ctx context.Context, db *mongo.Database, apiURL string,
	committed mongoBinaryIssueReceipt, writer, viewer *http.Cookie, originalWorker mongoFixtureProcess, startPeer func(string) mongoFixtureProcess,
) {
	t.Helper()
	runs, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	issueID, runID := committed.Task.IssueID, committed.Task.RunID
	awaitMongoWorkbench(t, ctx, "original native Runner cleanup before Worker restart", func() bool {
		run, found := runs.RunState(runID)
		if !found || run.WorkspaceCleanedAt.IsZero() || run.AdmissionState != "released" {
			return false
		}
		for _, task := range registry.RunnerTasks() {
			if task.RunID == runID && task.RunnerID == run.ExecutionContext.ExecutionRunnerID &&
				task.Action == domain.RunnerTaskActionCleanupRun && task.Status == domain.RunnerTaskSuccess {
				return true
			}
		}
		return false
	})
	originalWorker.stop()
	if *originalWorker.exitErr != nil {
		t.Fatal("original Worker did not shut down cleanly")
	}
	before, found := runs.RunState(runID)
	gate := before.Nodes["gate"]
	if !found || before.Status != "succeeded" || before.Revision <= 1 || gate == nil || gate.Approval == nil {
		t.Fatal("historical fixture requires the real completed Run and persisted revision")
	}

	// Recreate the state left by a v18 Worker without issue Task projection.
	// The original native Run, gate decision and dispatch acknowledgement are untouched.
	issues, err := executionmongo.OpenIssuesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := issues.PatchIssue(issueID, func(issue *domain.Issue) error {
		issue.Status = "in_progress"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	commands := db.Collection("execution_issue_dispatches")
	filter := bson.D{{Key: "_id.issue_id", Value: issueID}, {Key: "_id.key", Value: committed.ID.Key},
		{Key: "run_id", Value: runID}, {Key: "task_id", Value: committed.Task.ID}}
	result, err := commands.UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: bson.D{
		{Key: "progress.status", Value: committed.Task.Status}, {Key: "progress.run_revision", Value: before.Revision - 1},
		{Key: "progress.updated_at", Value: committed.Task.UpdatedAt},
	}}})
	if err != nil || result.MatchedCount != 1 {
		t.Fatalf("could not seed the original receipt with stale v18 progress: %v", err)
	}
	call := mongoExecutionHTTPCall(t, ctx)
	readIssue := func(base string) domain.Issue {
		t.Helper()
		var response struct{ Issue domain.Issue }
		call(base, http.MethodGet, "/api/issues/"+issueID, nil, viewer, http.StatusOK, &response)
		return response.Issue
	}
	readRole := func(base string) string {
		t.Helper()
		var health struct{ Role string }
		call(base, http.MethodGet, "/api/health", nil, nil, http.StatusOK, &health)
		return health.Role
	}
	observerURL := executionProcessURL(t, ctx, startPeer("api"))
	if readRole(observerURL) != "api" || readIssue(observerURL).Status != "in_progress" {
		t.Fatal("fresh API-only readiness did not expose the historical Issue without repairing it")
	}
	// Cover the real startup page budget while only API processes and the
	// native Runner are alive. Read endpoints must leave the seed untouched.
	watch := time.NewTimer(2250 * time.Millisecond)
	defer watch.Stop()
	poll := time.NewTicker(150 * time.Millisecond)
	defer poll.Stop()
	for observing := true; observing; {
		select {
		case <-ctx.Done():
			t.Fatal("API-only observation exceeded the fixture deadline")
		case <-watch.C:
			observing = false
		case <-poll.C:
			if current := readIssue(observerURL); current.Status != "in_progress" || current.LatestTaskID != committed.Task.ID {
				t.Fatal("API-only startup or read mutated historical Issue Task progress")
			}
		}
	}
	var stale mongoBinaryIssueReceipt
	if err := commands.FindOne(ctx, filter).Decode(&stale); err != nil || stale.Progress.Status != committed.Task.Status || stale.Progress.RunRevision != before.Revision-1 {
		t.Fatalf("API-only start modified persisted progress before a Worker was available: %v", err)
	}

	workerURL := executionProcessURL(t, ctx, startPeer("worker"))
	if readRole(workerURL) != "worker" {
		t.Fatal("reconciliation successor did not start in its production Worker role")
	}
	awaitMongoWorkbench(t, ctx, "a restarted Worker reconciling historical Issue progress", func() bool {
		issue := readIssue(apiURL)
		return issue.Status == "in_review" && issue.LatestTaskID == committed.Task.ID
	})
	var repaired mongoBinaryIssueReceipt
	if err := commands.FindOne(ctx, filter).Decode(&repaired); err != nil || repaired.Progress.Status != "completed" ||
		repaired.Progress.RunRevision != before.Revision || repaired.Task.Status != committed.Task.Status ||
		repaired.Task.ID != committed.Task.ID || repaired.Task.RunID != runID {
		t.Fatalf("restarted Worker did not repair the current Task while preserving its original receipt: %v", err)
	}
	after, found := runs.RunState(runID)
	if !found || after.Revision != before.Revision || after.Status != before.Status || after.Nodes["gate"] == nil ||
		after.Nodes["gate"].Approval == nil || gate.Approval.UserID != after.Nodes["gate"].Approval.UserID {
		t.Fatal("Worker reconciliation changed the original Run revision or approval")
	}
	var replay domain.Task
	call(apiURL, http.MethodPost, "/api/issues/"+issueID+"/dispatch", map[string]string{
		"runnerId": before.ExecutionContext.ExecutionRunnerID, "dispatchKey": committed.ID.Key,
	}, writer, http.StatusCreated, &replay)
	if replay.ID != committed.Task.ID || replay.RunID != runID || replay.Status != committed.Task.Status || replay.DispatchMode != committed.Task.DispatchMode {
		t.Fatal("the same exact dispatch no longer returns the original Task after Worker repair")
	}
	t.Logf("production Worker reconciled issue=%s task=%s run=%s revision=%d after API-only observation", issueID, committed.Task.ID, runID, after.Revision)
}
