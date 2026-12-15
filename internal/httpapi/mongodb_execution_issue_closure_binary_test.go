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

	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoExecutionBinaryBrowserClosesAndReopensIssue(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") == "" {
		t.Skip("provide MANTIS_EXECUTION_PLAYWRIGHT for the native Runner issue closure fixture")
	}
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{separateWorker: true, issueDispatch: true, issueClosure: true})
}

func verifyMongoBinaryIssueClosure(t *testing.T, ctx context.Context, db *mongo.Database, apiURL, peerURL string,
	issue domain.Issue, runnerID string, committed mongoBinaryIssueReceipt, writer, viewer *http.Cookie, writerID int64,
) {
	t.Helper()
	browser := exec.CommandContext(ctx, "node", "../../e2e/mantis/mongodb-execution-issue-closure.mjs")
	browser.Env = append(os.Environ(), "MANTIS_TEST_EXECUTION_URL="+apiURL,
		"MANTIS_TEST_EXECUTION_ISSUE="+issue.ID, "MANTIS_TEST_EXECUTION_ISSUE_TITLE="+issue.Title,
		"MANTIS_TEST_EXECUTION_PROJECT="+issue.ProjectID, "MANTIS_TEST_EXECUTION_RUN="+committed.Task.RunID,
		"MANTIS_TEST_EXECUTION_TASK="+committed.Task.ID, "MANTIS_TEST_EXECUTION_RUNNER="+runnerID,
		"MANTIS_TEST_EXECUTION_PROOF="+executionBinaryProof, "MANTIS_TEST_EXECUTION_WRITER="+writer.Value,
		"MANTIS_TEST_EXECUTION_VIEWER="+viewer.Value)
	output, err := browser.CombinedOutput()
	clean := strings.NewReplacer(writer.Value, "[redacted]", viewer.Value, "[redacted]").Replace(strings.TrimSpace(string(output)))
	if err != nil {
		t.Fatalf("packaged MongoDB issue closure: %v\n%s", err, clean)
	}
	var browserReceipt struct {
		Issue       string `json:"issue"`
		RunID       string `json:"runId"`
		TaskID      string `json:"taskId"`
		Closed      int    `json:"closed"`
		Reopened    int    `json:"reopened"`
		ViewerClose int    `json:"viewerClose"`
	}
	if err := json.Unmarshal([]byte(clean), &browserReceipt); err != nil || browserReceipt.Issue != issue.ID ||
		browserReceipt.RunID != committed.Task.RunID || browserReceipt.TaskID != committed.Task.ID ||
		browserReceipt.Closed != http.StatusOK || browserReceipt.Reopened != http.StatusOK || browserReceipt.ViewerClose != http.StatusForbidden {
		t.Fatalf("packaged closure did not return the authorized original Issue, Task and Run: %v\n%s", err, clean)
	}
	t.Logf("packaged Chromium issue closure receipt %s", clean)

	call := mongoExecutionHTTPCall(t, ctx)
	issuePath := "/api/issues/" + issue.ID
	var detail struct{ Issue domain.Issue }
	call(peerURL, http.MethodGet, issuePath, nil, viewer, http.StatusOK, &detail)
	if detail.Issue.ID != issue.ID || detail.Issue.Status != "todo" || detail.Issue.LatestTaskID != committed.Task.ID {
		t.Fatal("peer API did not read the reopened Issue with the original Task")
	}
	var replay domain.Task
	call(peerURL, http.MethodPost, issuePath+"/dispatch", map[string]string{"runnerId": runnerID, "dispatchKey": committed.ID.Key},
		writer, http.StatusCreated, &replay)
	if replay.ID != committed.Task.ID || replay.RunID != committed.Task.RunID || replay.Status != committed.Task.Status ||
		replay.DispatchMode != committed.Task.DispatchMode {
		t.Fatal("closing/reopening the Issue changed the original immutable dispatch receipt")
	}
	issues, err := executionmongo.OpenIssuesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	stored, found := issues.Issue(issue.ID)
	if !found || len(stored.Operations) < 2 {
		t.Fatal("closure and reopen did not persist its actor audit")
	}
	decisions := stored.Operations[len(stored.Operations)-2:]
	if decisions[0].Action != "close" || decisions[1].Action != "reopen" ||
		decisions[0].ActorUserID != writerID || decisions[1].ActorUserID != writerID {
		t.Fatalf("MongoDB omitted the writer's ordered closure decisions: %+v", decisions)
	}
}
