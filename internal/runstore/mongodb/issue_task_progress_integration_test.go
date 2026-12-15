// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoIssueTaskProgressFencesOlderRunAfterRerun(t *testing.T) {
	f, issues, api, first := newMongoIssueDispatchFixture(t)
	worker := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	original := startIssueProgressFixture(t, f.ctx, issues, api, first, "issue-progress-first")
	waiting := original.Run
	waiting.Status = "waiting"
	waiting.Nodes = map[string]*domain.NodeRun{"gate": {NodeID: "gate", Status: "waiting_approval", Attempt: 1}}
	if err := worker.PutRun(waiting); err != nil {
		t.Fatal(err)
	}
	assertIssueTaskProgress(t, f.ctx, f.runs.db, first, original, "running")
	if issue, _ := issues.Issue(first.IssueID); issue.Status != "in_progress" {
		t.Fatalf("a waiting gate changed the legacy issue status: %q", issue.Status)
	}

	second := first
	second.Mode, second.Key = "rerun", "issue-progress-rerun"
	second.Fingerprint = digestBytes([]byte(second.Key))
	latest := startIssueProgressFixture(t, f.ctx, issues, api, second, "issue-progress-latest")
	if latest.Run.Status != "queued" {
		t.Fatalf("one occupied Runner slot should leave the rerun queued: %q", latest.Run.Status)
	}
	settling, found := worker.RunState(original.Run.ID)
	if !found {
		t.Fatal("original run missing from worker")
	}
	settling.Status, settling.Nodes["gate"].Status = "succeeded", "succeeded"
	start := make(chan struct{})
	finished := make(chan error, 2)
	go func() {
		<-start
		finished <- worker.PutRun(settling)
	}()
	go func() {
		<-start
		changed, err := api.CancelQueuedRun(latest.Run.ID)
		if err == nil && !changed {
			err = errors.New("rerun did not cancel from its original queue entry")
		}
		finished <- err
	}()
	close(start)
	for range 2 {
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
	}
	assertIssueTaskProgress(t, f.ctx, f.runs.db, first, original, "completed")
	assertIssueTaskProgress(t, f.ctx, f.runs.db, second, latest, "cancelled")
	issue, found := issues.Issue(first.IssueID)
	if !found || issue.LatestTaskID != latest.Task.ID || issue.Status != "cancelled" || len(issue.Operations) != 2 ||
		issue.Operations[0].ActorUserID != first.ActorID || issue.Operations[1].ActorUserID != second.ActorID {
		t.Fatalf("the older success overrode the accepted rerun or writer audit: %+v", issue)
	}
	for _, entry := range []struct {
		intent IssueDispatchIntent
		result IssueDispatchResult
	}{{first, original}, {second, latest}} {
		replay, err := api.LookupIssueDispatch(f.ctx, entry.intent)
		if err != nil || replay.Created || replay.Task.Status != entry.result.Task.Status ||
			replay.Task.ID != entry.result.Task.ID || replay.Run.ID != entry.result.Run.ID {
			t.Fatalf("Task progress changed the original dispatch acknowledgement: %+v %v", replay, err)
		}
	}
}

func TestMongoIssueTaskProgressRejectsQueuedTargetAndPreservesMovedIssue(t *testing.T) {
	f, issues, api, first := newMongoIssueDispatchFixture(t)
	original := startIssueProgressFixture(t, f.ctx, issues, api, first, "issue-origin-held")
	second := first
	second.Mode, second.Key = "rerun", "issue-origin-denied"
	second.Fingerprint = digestBytes([]byte(second.Key))
	latest := startIssueProgressFixture(t, f.ctx, issues, api, second, "issue-target-queued")
	if latest.Run.Status != "queued" {
		t.Fatal("target rejection fixture did not queue behind the first run")
	}
	f.share(t, "issue-runner", 71)
	changed, err := api.PromoteFixedQueuedRuns(f.ctx)
	if err != nil || len(changed.Settled) != 1 || changed.Settled[0] != latest.Run.ID {
		t.Fatalf("queue worker did not settle the run with the revoked target: %+v %v", changed, err)
	}
	assertIssueTaskProgress(t, f.ctx, f.runs.db, second, latest, "failed")
	if issue, _ := issues.Issue(first.IssueID); issue.Status != "blocked" || issue.LatestTaskID != latest.Task.ID {
		t.Fatalf("latest target failure did not block the requirement: %+v", issue)
	}

	original.Run.Status = "succeeded"
	if err := api.PutRun(original.Run); err != nil {
		t.Fatal(err)
	}
	f.share(t, "issue-runner", 71, first.ProjectID)
	third := second
	third.Key = "issue-origin-before-move"
	third.Fingerprint = digestBytes([]byte(third.Key))
	beforeMove := startIssueProgressFixture(t, f.ctx, issues, api, third, "issue-target-before-move")
	const destination = "issue-task-moved-project"
	f.project(t, destination, 71)
	if _, err := issues.PatchIssue(first.IssueID, func(issue *domain.Issue) error {
		issue.ProjectID, issue.Status = destination, "todo"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	beforeMove.Run.Status = "succeeded"
	if err := api.PutRun(beforeMove.Run); err != nil {
		t.Fatal(err)
	}
	assertIssueTaskProgress(t, f.ctx, f.runs.db, third, beforeMove, "completed")
	issue, found := issues.Issue(first.IssueID)
	if !found || issue.ProjectID != destination || issue.Status != "todo" || issue.LatestTaskID != beforeMove.Task.ID {
		t.Fatalf("a source-project run touched the moved issue: %+v", issue)
	}
}

func TestMongoIssueTaskProgressRollsBackWithRun(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	original := startIssueProgressFixture(t, f.ctx, issues, api, intent, "issue-progress-rollback")
	setValidator := func(rule bson.D) {
		t.Helper()
		if err := f.runs.db.RunCommand(f.ctx, bson.D{{Key: "collMod", Value: issueDispatchReceipts}, {Key: "validator", Value: rule}}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	setValidator(bson.D{{Key: "progress.status", Value: bson.D{{Key: "$ne", Value: "completed"}}}})
	next := original.Run
	next.Status = "succeeded"
	var failed mongo.ServerError
	if err := api.PutRun(next); !errors.As(err, &failed) || !failed.HasErrorCode(121) {
		t.Fatalf("fixture did not reject the final Task projection write: %v", err)
	}
	actual, found := api.RunState(original.Run.ID)
	if !found || actual.Status != "running" || actual.Revision != original.Run.Revision {
		t.Fatalf("task projection failure committed the Run: %+v", actual)
	}
	assertIssueTaskProgress(t, f.ctx, f.runs.db, intent, original, "running")
	if issue, _ := issues.Issue(intent.IssueID); issue.Status != "in_progress" {
		t.Fatalf("task projection failure committed the Issue: %+v", issue)
	}

	setValidator(bson.D{})
	if err := api.PutRun(next); err != nil {
		t.Fatal(err)
	}
	assertIssueTaskProgress(t, f.ctx, f.runs.db, intent, original, "completed")
	if issue, _ := issues.Issue(intent.IssueID); issue.Status != "in_review" || issue.LatestTaskID != original.Task.ID {
		t.Fatalf("successful Run did not update the Issue in the original transaction: %+v", issue)
	}
}

func TestMongoIssueTaskProgressWaitsForActiveNodesAfterFailure(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	original := startIssueProgressFixture(t, f.ctx, issues, api, intent, "issue-progress-active-failure")
	run := original.Run
	run.Status = "failed"
	run.Nodes = map[string]*domain.NodeRun{"still-running": {NodeID: "still-running", Status: "running", Attempt: 1}}
	if err := api.PutRun(run); err != nil {
		t.Fatal(err)
	}
	assertIssueTaskProgress(t, f.ctx, f.runs.db, intent, original, "running")
	if issue, _ := issues.Issue(intent.IssueID); issue.Status != "in_progress" {
		t.Fatalf("the issue was settled before an active node finished: %+v", issue)
	}
	current, found := api.RunState(run.ID)
	if !found || current.Nodes["still-running"] == nil {
		t.Fatal("active node was not retained on the terminal run")
	}
	current.Nodes["still-running"].Status = "failed"
	if err := api.PutRun(current); err != nil {
		t.Fatal(err)
	}
	assertIssueTaskProgress(t, f.ctx, f.runs.db, intent, original, "failed")
	if issue, _ := issues.Issue(intent.IssueID); issue.Status != "blocked" {
		t.Fatalf("the issue did not settle when the last active node finished: %+v", issue)
	}
}

func TestMongoIssueVersionedEditFencesDispatchProgressAndWriter(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	stale, version, err := issues.IssueForEdit(f.ctx, intent.IssueID)
	if err != nil {
		t.Fatal(err)
	}
	original := startIssueProgressFixture(t, f.ctx, issues, api, intent, "issue-edit-fence")
	stale.Title, stale.Status, stale.LatestTaskID = "Stale edit", "todo", ""
	if err := issues.PutIssueAtVersion(f.ctx, stale, intent.ProjectID, version, intent.ActorID); !errors.Is(err, issuestore.ErrIssueEditStale) {
		t.Fatalf("writer's stale snapshot overwrote an accepted dispatch: %v", err)
	}
	current, version, err := issues.IssueForEdit(f.ctx, intent.IssueID)
	if err != nil || current.LatestTaskID != original.Task.ID || current.Status != "in_progress" || len(current.Operations) != 1 ||
		current.Operations[0].ActorUserID != intent.ActorID || current.Title == stale.Title {
		t.Fatalf("dispatch's Task pointer, status, title or audit changed: %+v %v", current, err)
	}
	f.projectRole(t, intent.ProjectID, intent.ActorID, domain.ProjectRoleViewer)
	current.Title = "Revoked writer edit"
	if err := issues.PutIssueAtVersion(f.ctx, current, intent.ProjectID, version, intent.ActorID); !errors.Is(err, issuestore.ErrIssueEditForbidden) {
		t.Fatalf("revoked writer's previously authorized snapshot could still be saved: %v", err)
	}
	f.projectRole(t, intent.ProjectID, intent.ActorID, domain.ProjectRoleMember)
	current.Title, current.LatestTaskID, current.Status = "Authorized fresh title", "client-selected-task", "todo"
	if err := issues.PutIssueAtVersion(f.ctx, current, intent.ProjectID, version, intent.ActorID); err != nil {
		t.Fatal(err)
	}
	updated, found := issues.Issue(intent.IssueID)
	if !found || updated.Title != current.Title || updated.LatestTaskID != original.Task.ID || updated.Status != "in_progress" || len(updated.Operations) != 1 {
		t.Fatalf("authorized edit changed lifecycle-owned fields: %+v", updated)
	}
}

func startIssueProgressFixture(t *testing.T, ctx context.Context, issues *IssuesRepo, api *FixedTargetLifecycle, intent IssueDispatchIntent, runID string) IssueDispatchResult {
	t.Helper()
	issue, digest := issueDispatchSourceFixture(t, ctx, issues, intent)
	draft := issueDispatchRunFixture(issue, intent, runID)
	result, err := api.CreateIssueDispatchedRun(ctx, IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest}, draft)
	if err != nil || !result.Created || result.Run.ID != runID {
		t.Fatalf("issue dispatch did not create the requested fixture: %+v %v", result, err)
	}
	return result
}

func assertIssueTaskProgress(t *testing.T, ctx context.Context, db *mongo.Database, intent IssueDispatchIntent, original IssueDispatchResult, status string) {
	t.Helper()
	var receipt issueDispatchReceipt
	err := db.Collection(issueDispatchReceipts).FindOne(ctx, idFilter(issueDispatchIdentity(intent))).Decode(&receipt)
	if err != nil || receipt.Progress == nil || receipt.Progress.Status != status || receipt.Progress.RunRevision < original.Run.Revision ||
		receipt.Task.ID != original.Task.ID || receipt.Task.RunID != original.Run.ID || receipt.Task.Status != original.Task.Status {
		t.Fatalf("wrong mutable progress or original Task receipt, want %q: %+v %v", status, receipt, err)
	}
}
