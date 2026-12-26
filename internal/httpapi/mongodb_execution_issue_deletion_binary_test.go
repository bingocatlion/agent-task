// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoExecutionBinaryBrowserDeletesSettledIssue(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") == "" {
		t.Skip("provide MANTIS_EXECUTION_PLAYWRIGHT for the native Runner issue deletion fixture")
	}
	t.Log("issue_deletion_checkpoint=fixture-started")
	testMongoExecutionBinaryHubApproval(t, mongoExecutionBinaryScenario{separateWorker: true, issueDispatch: true, issueDeletion: true})
}

func verifyMongoBinaryIssueDeletion(t *testing.T, ctx context.Context, db *mongo.Database, apiURL, peerURL string,
	issue domain.Issue, runnerID string, writer, viewer *http.Cookie, writerID int64,
) {
	t.Helper()
	t.Log("issue_deletion_checkpoint=invoke-browser")
	browser := exec.CommandContext(ctx, "node", "../../e2e/mantis/mongodb-execution-issue-deletion.mjs")
	browser.Env = append(os.Environ(), "MANTIS_TEST_EXECUTION_URL="+apiURL, "MANTIS_TEST_EXECUTION_PEER_URL="+peerURL,
		"MANTIS_TEST_EXECUTION_ISSUE="+issue.ID, "MANTIS_TEST_EXECUTION_ISSUE_TITLE="+issue.Title,
		"MANTIS_TEST_EXECUTION_PROJECT="+issue.ProjectID, "MANTIS_TEST_EXECUTION_RUNNER="+runnerID,
		"MANTIS_TEST_EXECUTION_PROOF="+executionBinaryProof, "MANTIS_TEST_EXECUTION_WRITER="+writer.Value,
		"MANTIS_TEST_EXECUTION_VIEWER="+viewer.Value)
	output, err := browser.CombinedOutput()
	clean := strings.NewReplacer(writer.Value, "[redacted]", viewer.Value, "[redacted]").Replace(strings.TrimSpace(string(output)))
	if err != nil {
		t.Fatalf("packaged MongoDB issue deletion: %v\n%s", err, clean)
	}
	t.Log("issue_deletion_checkpoint=verify-browser-receipt")
	var result struct {
		Issue                   string
		TaskID                  string
		RunID                   string
		Active                  int
		Confirmation            int
		ConfirmationBusyReplies int
		FirstStatus             int
		Deleted                 int
		ViewerDelete            int
		SDKDelete               bool
		NativeProof             bool
	}
	if err := json.Unmarshal([]byte(clean), &result); err != nil || result.Issue != issue.ID || result.TaskID == "" || result.RunID == "" ||
		result.Active != http.StatusConflict || result.Confirmation != http.StatusConflict || result.Deleted != http.StatusNoContent ||
		result.FirstStatus != http.StatusNoContent && result.FirstStatus != http.StatusAccepted ||
		result.ViewerDelete != http.StatusForbidden || !result.SDKDelete || !result.NativeProof {
		t.Fatalf("packaged issue deletion did not return the exact acceptance receipt: %v\n%s", err, clean)
	}
	if result.ConfirmationBusyReplies > 0 {
		t.Log("issue_deletion_checkpoint=confirmation-busy-observed")
	}

	t.Log("issue_deletion_checkpoint=verify-deletion-ledger")
	var command struct {
		ProjectID   string    `bson:"project_id"`
		ActorID     int64     `bson:"actor_id"`
		Force       bool      `bson:"force"`
		AcceptedAt  time.Time `bson:"accepted_at"`
		CompletedAt time.Time `bson:"completed_at"`
	}
	if err := db.Collection("execution_issue_deletions").FindOne(ctx, bson.D{{Key: "_id", Value: issue.ID}}).Decode(&command); err != nil ||
		command.ProjectID != issue.ProjectID || command.ActorID != writerID || !command.Force || command.AcceptedAt.IsZero() ||
		command.CompletedAt.IsZero() || command.CompletedAt.Before(command.AcceptedAt) {
		t.Fatalf("original writer's force deletion did not durably complete: %+v %v", command, err)
	}
	var member struct {
		RootID       string    `bson:"root_id"`
		RunnerID     string    `bson:"runner_id"`
		Terminal     string    `bson:"terminal"`
		NeverStarted bool      `bson:"never_started"`
		Removed      bool      `bson:"removed"`
		CleanupAt    time.Time `bson:"cleanup_at"`
	}
	filter := bson.D{{Key: "_id.issue_id", Value: issue.ID}, {Key: "_id.run_id", Value: result.RunID}}
	if err := db.Collection("execution_issue_deletion_runs").FindOne(ctx, filter).Decode(&member); err != nil ||
		member.RootID != result.RunID || member.RunnerID != runnerID || member.Terminal != "succeeded" ||
		member.NeverStarted || !member.Removed || member.CleanupAt.IsZero() || member.CleanupAt.After(command.CompletedAt) {
		t.Fatalf("the deletion manifest lost the original settled native Run or its cleanup proof: %+v %v", member, err)
	}

	t.Log("issue_deletion_checkpoint=verify-original-dispatch")
	commands := db.Collection("execution_issue_dispatches")
	filter = bson.D{{Key: "_id.issue_id", Value: issue.ID}}
	count, err := commands.CountDocuments(ctx, filter)
	if err != nil || count != 1 {
		t.Fatalf("expected one original Issue dispatch receipt after removal, got %d: %v", count, err)
	}
	var committed mongoBinaryIssueReceipt
	if err := commands.FindOne(ctx, filter).Decode(&committed); err != nil || !runDispatchKeyPattern.MatchString(committed.ID.Key) ||
		committed.Task.ID != result.TaskID || committed.Task.Status != "running" || committed.Task.RunID != result.RunID ||
		committed.Task.IssueID != issue.ID || committed.Progress.Status != "completed" || committed.Progress.RunRevision <= 0 {
		t.Fatal("removal lost or altered the original immutable Task or its terminal progress")
	}
	runs, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	key := (issuestore.DispatchIntent{IssueID: issue.ID, Key: committed.ID.Key}).RunDispatchKey()
	if _, err := runs.RunForDispatch(issue.ProjectID, key, ""); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
		t.Fatalf("original dispatch did not return its retained Run tombstone: %v", err)
	}
	t.Log("issue_deletion_checkpoint=verify-runner-cleanup")
	registry, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	scriptAttempts, nativeCleanup := 0, false
	for _, task := range registry.RunnerTasks() {
		if task.RunID != result.RunID || task.RunnerID != runnerID || task.Status != domain.RunnerTaskSuccess {
			continue
		}
		if task.NodeID == "proof" && task.Attempt == 1 && task.Workspace != "" {
			scriptAttempts++
		}
		if task.Action == domain.RunnerTaskActionCleanupRun && task.CompletedAt != nil && !task.CompletedAt.Before(member.CleanupAt) {
			nativeCleanup = true
		}
	}
	if scriptAttempts != 1 || !nativeCleanup {
		t.Fatalf("expected the original native script attempt and exact Runner cleanup receipt; attempts=%d cleanup=%t", scriptAttempts, nativeCleanup)
	}
	t.Logf("packaged Chromium issue deletion with durable receipts %s", clean)
}
