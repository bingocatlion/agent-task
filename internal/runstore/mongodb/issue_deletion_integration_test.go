// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoIssueDeletionNoHistoryKeepsScopedTombstone(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	actor := issuestore.ClosureActor{ID: intent.ActorID, Name: "writer"}
	issue, digest := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	if err := issues.PutCommentForScope(f.ctx, domain.IssueComment{ID: "original-comment", IssueID: issue.ID, Body: "delete me"}, issue.ProjectID); err != nil {
		t.Fatal(err)
	}
	f.projectRole(t, issue.ProjectID, actor.ID, domain.ProjectRoleViewer)
	if _, err := peer.DeleteIssueStep(f.ctx, issue.ID, issue.ProjectID, actor, false); !errors.Is(err, issuestore.ErrIssueEditForbidden) {
		t.Fatalf("viewer began a destructive Issue command: %v", err)
	}
	f.projectRole(t, issue.ProjectID, actor.ID, domain.ProjectRoleMember)
	if step, err := api.DeleteIssueStep(f.ctx, issue.ID, issue.ProjectID, actor, false); err != nil || !step.Done {
		t.Fatalf("no-history Issue did not commit deletion: %+v %v", step, err)
	}
	if _, ok := issues.Issue(issue.ID); ok || len(issues.Comments(issue.ID)) != 0 {
		t.Fatal("deleted Issue or comments remain")
	}
	if err := issues.PutIssue(issue); !errors.Is(err, issuestore.ErrIssueDeleting) {
		t.Fatalf("tombstoned ID was reusable: %v", err)
	}
	image := issuestore.Image{ID: "late", Name: "late.png", MediaType: "image/png", Data: []byte("\x89PNG\r\n\x1a\nfixture")}
	if err := issues.CreateIssueWithImages(issue, []issuestore.Image{image}); !errors.Is(err, issuestore.ErrIssueDeleting) {
		t.Fatalf("attachment path recreated a tombstoned ID: %v", err)
	}
	if _, err := peer.CreateIssueDispatchedRun(f.ctx, IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest},
		issueDispatchRunFixture(issue, intent, "raced-empty-delete")); !errors.Is(err, issuestore.ErrIssueNotFound) {
		t.Fatalf("previously prepared dispatch survived deletion: %v", err)
	}
	if step, err := peer.DeleteIssueStep(f.ctx, issue.ID, issue.ProjectID, actor, false); err != nil || !step.Done {
		t.Fatalf("matching deletion retry lost its receipt: %+v %v", step, err)
	}
	if _, err := peer.DeleteIssueStep(f.ctx, issue.ID, issue.ProjectID, actor, true); !errors.Is(err, issuestore.ErrIssueDeletionConflict) {
		t.Fatalf("completed default command accepted mismatched force: %v", err)
	}
}

func TestMongoIssueDeletionResumesOnlyAfterExactRunnerCleanup(t *testing.T) {
	f, issues, api, first := newMongoIssueDispatchFixture(t)
	peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	actor := issuestore.ClosureActor{ID: first.ActorID, Name: "writer"}
	original := startIssueProgressFixture(t, f.ctx, issues, api, first, "issue-delete-a-original")
	completed := original.Run
	completed.Status = "succeeded"
	if err := api.PutRun(completed); err != nil {
		t.Fatal(err)
	}
	second := first
	second.Key, second.Mode = "issue-delete-rerun", "rerun"
	second.Fingerprint = digestBytes([]byte(second.Key))
	latest := startIssueProgressFixture(t, f.ctx, issues, peer, second, "issue-delete-z-newer")
	latest.Run.Status = "succeeded"
	if err := api.PutRun(latest.Run); err != nil {
		t.Fatal(err)
	}
	claim := func(runID string) domain.Run {
		t.Helper()
		if ok, err := api.ClaimRunWorkspaceCleanup(runID, time.Now().UTC()); err != nil || !ok {
			t.Fatalf("claim workspace cleanup: %t %v", ok, err)
		}
		run, _ := api.RunState(runID)
		if run.WorkspaceCleanedAt.IsZero() {
			t.Fatal("workspace claim did not record its cleanup epoch")
		}
		return run
	}
	finish := func(run domain.Run, id, runner string, age time.Duration) {
		t.Helper()
		when := run.WorkspaceCleanedAt.Add(age)
		if err := f.runners.PutRunnerTask(domain.RunnerTask{ID: id, RunID: run.ID, RunnerID: runner,
			Provider: "terminal", Action: domain.RunnerTaskActionCleanupRun, Status: domain.RunnerTaskSuccess, CompletedAt: &when}); err != nil {
			t.Fatal(err)
		}
	}
	later := claim(latest.Run.ID)
	finish(later, "proved-later", later.ExecutionContext.ExecutionRunnerID, time.Second)
	if _, err := api.DeleteIssueStep(f.ctx, first.IssueID, first.ProjectID, actor, false); !errors.Is(err, issuestore.ErrIssueForceRequired) {
		t.Fatalf("history accepted without force: %v", err)
	}
	if step, err := api.DeleteIssueStep(f.ctx, first.IssueID, first.ProjectID, actor, true); err != nil || step.Done || step.CleanupRunID != "" {
		t.Fatalf("first step did not remove only the proved member: %+v %v", step, err)
	}
	if _, found := api.RunState(latest.Run.ID); found {
		t.Fatal("proved Run graph remains after its durable advance")
	}
	fenced, found := peer.RunState(original.Run.ID)
	if !found || fenced.Generation <= original.Run.Generation || !errors.Is(api.PutRun(completed), runstore.ErrRunDispatchClosed) {
		t.Fatal("unproved Run vanished or remained writable by its old worker")
	}
	if err := issues.PutCommentForScope(f.ctx, domain.IssueComment{ID: "late", IssueID: first.IssueID, Body: "late"}, first.ProjectID); !errors.Is(err, issuestore.ErrIssueDeleting) {
		t.Fatalf("late comment crossed the deletion fence: %v", err)
	}
	if _, err := issues.PatchIssue(first.IssueID, func(issue *domain.Issue) error { issue.Title = "late"; return nil }); !errors.Is(err, issuestore.ErrIssueDeleting) {
		t.Fatalf("late edit crossed the deletion fence: %v", err)
	}
	if _, err := peer.ReopenExecutionIssue(f.ctx, first.IssueID, first.ProjectID, actor); !errors.Is(err, issuestore.ErrIssueDeleting) {
		t.Fatalf("reopen crossed the deletion fence: %v", err)
	}
	if _, err := peer.LookupIssueDispatch(f.ctx, first); !errors.Is(err, issuestore.ErrIssueDeleting) {
		t.Fatalf("Issue replay escaped the pending deletion guard: %v", err)
	}
	if _, err := peer.DeleteIssueStep(f.ctx, first.IssueID, first.ProjectID, actor, false); !errors.Is(err, issuestore.ErrIssueForceRequired) {
		t.Fatalf("pending command accepted a default retry of force deletion: %v", err)
	}
	f.projectRole(t, first.ProjectID, actor.ID, domain.ProjectRoleViewer)
	if _, err := peer.DeleteIssueStep(f.ctx, first.IssueID, first.ProjectID, actor, true); !errors.Is(err, issuestore.ErrIssueEditForbidden) {
		t.Fatalf("revoked writer resumed deletion: %v", err)
	}
	f.projectRole(t, first.ProjectID, actor.ID, domain.ProjectRoleMember)

	root := claim(original.Run.ID)
	finish(root, "stale-root-cleanup", root.ExecutionContext.ExecutionRunnerID, -time.Second)
	finish(root, "foreign-root-cleanup", "foreign-runner", time.Second)
	if step, err := peer.DeleteIssueStep(f.ctx, first.IssueID, first.ProjectID, actor, true); err != nil || step.Done || step.CleanupRunID != original.Run.ID {
		t.Fatalf("stale or foreign cleanup was treated as proof: %+v %v", step, err)
	}
	finish(root, "proved-root-cleanup", root.ExecutionContext.ExecutionRunnerID, time.Second)
	if step, err := peer.DeleteIssueStep(f.ctx, first.IssueID, first.ProjectID, actor, true); err != nil || step.Done || step.CleanupRunID != "" {
		t.Fatalf("later exact cleanup did not advance the existing manifest: %+v %v", step, err)
	}
	if step, err := api.DeleteIssueStep(f.ctx, first.IssueID, first.ProjectID, actor, true); err != nil || !step.Done {
		t.Fatalf("last manifest member did not finalize deletion: %+v %v", step, err)
	}
	for _, intent := range []IssueDispatchIntent{first, second} {
		if _, err := peer.RunForDispatch(intent.ProjectID, intent.RunDispatchKey(), intent.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
			t.Fatalf("original Run key lost its tombstone: %v", err)
		}
	}
	requireCount(t, f.ctx, f.runs.db.Collection(issueDeletionRuns), bson.D{{Key: "removed", Value: true}}, 2)
	requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 2)
}

func TestMongoIssueDeletionRefusesActiveAndMovedHistory(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	actor := issuestore.ClosureActor{ID: intent.ActorID, Name: "writer"}
	original := startIssueProgressFixture(t, f.ctx, issues, api, intent, "issue-delete-active-root")
	if _, err := api.DeleteIssueStep(f.ctx, intent.IssueID, intent.ProjectID, actor, true); !errors.Is(err, issuestore.ErrIssueBusy) {
		t.Fatalf("force bypassed an active linked Run: %v", err)
	}
	original.Run.Status = "succeeded"
	if err := api.PutRun(original.Run); err != nil {
		t.Fatal(err)
	}
	const destination = "moved-issue-delete-target"
	f.project(t, destination, actor.ID)
	if _, err := issues.PatchIssue(intent.IssueID, func(issue *domain.Issue) error {
		issue.ProjectID = destination
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := api.DeleteIssueStep(f.ctx, intent.IssueID, destination, actor, true); !errors.Is(err, issuestore.ErrIssueDeletionUnverified) {
		t.Fatalf("destination writer obtained authority over the frozen source Run: %v", err)
	}
	if _, found := api.RunState(original.Run.ID); !found {
		t.Fatal("out-of-scope Run was removed")
	}
	requireCount(t, f.ctx, f.runs.db.Collection(issueDeletionCommands), bson.D{}, 0)
}

func TestMongoIssueDeletionRequiresExplicitV19OfflineUpgrade(t *testing.T) {
	ctx, raw := testDatabase(t, nil)
	db := executionDatabase(raw)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 18
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	issues := IssuesRepo{db: db}
	issue := domain.Issue{ID: "issue-before-v19", ProjectID: "v18-project", Title: "Retain old work", Status: "todo", AssigneeUserID: 71, WorkflowID: "v18-loop"}
	if err := issues.PutIssue(issue); err != nil {
		t.Fatal(err)
	}
	before := rawIssueDispatchFixture(t, ctx, db.Collection(issueEntries), issue.ID)
	oldHistory, err := readHistory(ctx, db, plans)
	if err != nil || len(oldHistory) != prior {
		t.Fatalf("could not capture v18 history: %v", err)
	}
	if _, audit, err := OpenExecutionStores(ctx, db, nil); err == nil || audit.Version != prior ||
		len(audit.Pending) != schemaVersion-prior || audit.Pending[0].Version != prior+1 {
		t.Fatalf("runtime did not require explicit v19: %+v %v", audit, err)
	}
	registry := EngineInstancesRepo{db: db}
	if err := registry.HeartbeatEngineInstance(runstore.Instance{InstanceID: "old-execution-worker", Role: "worker"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	if audit, err := ApplyExecutionCatalog(ctx, db, false); err == nil || !strings.Contains(err.Error(), "stop all MongoDB execution") || audit.Version != prior {
		t.Fatalf("upgrade accepted an active old Worker: %+v %v", audit, err)
	}
	if err := registry.DeleteEngineInstance("old-execution-worker"); err != nil {
		t.Fatal(err)
	}
	audit, err := ApplyExecutionCatalog(ctx, db, false)
	if err != nil || audit.Version != schemaVersion || len(audit.Pending) != 0 {
		t.Fatalf("explicit offline upgrade did not publish v19: %+v %v", audit, err)
	}
	after, err := readHistory(ctx, db, plans)
	if err != nil || len(after) != schemaVersion || !slices.Equal(oldHistory, after[:prior]) ||
		!slices.Equal(before, rawIssueDispatchFixture(t, ctx, db.Collection(issueEntries), issue.ID)) {
		t.Fatal("v19 rewrote a previous Issue or migration record")
	}
}
