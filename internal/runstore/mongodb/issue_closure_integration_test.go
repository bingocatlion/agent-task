// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoIssueClosureSerializesWithFreshDispatch(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	actor := issuestore.ClosureActor{ID: intent.ActorID, Name: "writer"}
	issue, digest := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	command := IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest}
	draft := issueDispatchRunFixture(issue, intent, "issue-close-vs-dispatch")
	start := make(chan struct{})
	closed, dispatched := make(chan error, 1), make(chan error, 1)
	go func() {
		<-start
		_, err := peer.CloseExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor)
		closed <- err
	}()
	go func() {
		<-start
		_, err := api.CreateIssueDispatchedRun(f.ctx, command, draft)
		dispatched <- err
	}()
	close(start)
	closeErr, dispatchErr := <-closed, <-dispatched
	if closeErr == nil {
		if !errors.Is(dispatchErr, ErrIssueDispatchSourceChanged) && !errors.Is(dispatchErr, ErrIssueDispatchBlocked) {
			t.Fatalf("successful close allowed a prepared dispatch: %v", dispatchErr)
		}
		requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 0)
	} else if !errors.Is(closeErr, issuestore.ErrIssueCloseBusy) || dispatchErr != nil {
		t.Fatalf("close and dispatch had no single winner: close=%v dispatch=%v", closeErr, dispatchErr)
	} else {
		requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 1)
	}
	f.projectRole(t, intent.ProjectID, intent.ActorID, domain.ProjectRoleViewer)
	if _, err := peer.CloseExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor); !errors.Is(err, issuestore.ErrIssueEditForbidden) {
		t.Fatalf("revoked project's writer could still close: %v", err)
	}
}

func TestMongoIssueClosureFencesRestartOfLegacyRun(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	actor := issuestore.ClosureActor{ID: intent.ActorID, Name: "writer"}
	issue, _ := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	legacy := issueDispatchRunFixture(issue, intent, "legacy-close-vs-restart")
	legacy.Status = "failed"
	storeLegacyClosureRun(t, f.ctx, api.RunsRepo, legacy)
	if _, err := issues.PatchIssue(issue.ID, func(issue *domain.Issue) error {
		issue.LatestTaskID = legacy.ExecutionContext.TaskID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	current, found := peer.RunState(legacy.ID)
	if !found {
		t.Fatal("legacy root was not visible through the other client")
	}
	current.Status = "running"
	start := make(chan struct{})
	closed, restarted := make(chan error, 1), make(chan error, 1)
	go func() {
		<-start
		_, err := api.CloseExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor)
		closed <- err
	}()
	go func() {
		<-start
		restarted <- peer.PutRun(current)
	}()
	close(start)
	closeErr, restartErr := <-closed, <-restarted
	if closeErr == nil {
		if !errors.Is(restartErr, runstore.ErrRunDispatchClosed) {
			t.Fatalf("legacy restart was admitted after close: %v", restartErr)
		}
	} else if !errors.Is(closeErr, issuestore.ErrIssueCloseBusy) || restartErr != nil {
		t.Fatalf("legacy restart and close had no single winner: close=%v restart=%v", closeErr, restartErr)
	} else {
		settled, _ := peer.RunState(legacy.ID)
		settled.Status = "failed"
		if err := peer.PutRun(settled); err != nil {
			t.Fatal(err)
		}
		if _, err := api.CloseExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor); err != nil {
			t.Fatalf("settled legacy root still blocks close: %v", err)
		}
	}

	settled, _ := peer.RunState(legacy.ID)
	settled.Nodes = map[string]*domain.NodeRun{"late": {NodeID: "late", Status: "running"}}
	if err := peer.PutRun(settled); !errors.Is(err, runstore.ErrRunDispatchClosed) {
		t.Fatalf("late terminal write introduced active work after closure: %v", err)
	}
	if _, err := api.ReopenExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor); err != nil {
		t.Fatal(err)
	}
	settled, _ = peer.RunState(legacy.ID)
	settled.Status = "running"
	if err := peer.PutRun(settled); err != nil {
		t.Fatalf("genuinely settled legacy Run could not restart after explicit reopen: %v", err)
	}
}

func TestMongoIssueClosureRefusesIncompleteHistoryAndExternalReopen(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	actor := issuestore.ClosureActor{ID: intent.ActorID, Name: "writer"}
	issue, _ := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	root := issueDispatchRunFixture(issue, intent, "legacy-closure-root")
	root.Status = "failed"
	storeLegacyClosureRun(t, f.ctx, api.RunsRepo, root)
	child := issueDispatchRunFixture(issue, intent, "legacy-closure-child")
	child.Status = "failed"
	child.ExecutionContext.IssueID, child.ExecutionContext.TaskID, child.ExecutionContext.ParentRunID = "", "", root.ID
	child.Nodes = map[string]*domain.NodeRun{"unfinished": {NodeID: "unfinished", Status: "pending_input", Attempt: 1}}
	storeLegacyClosureRun(t, f.ctx, api.RunsRepo, child)
	if _, err := api.CloseExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor); !errors.Is(err, issuestore.ErrIssueCloseBusy) {
		t.Fatalf("legacy terminal descendant with a live node did not block close: %v", err)
	}
	settled, found := api.RunState(child.ID)
	if !found || settled.Nodes["unfinished"] == nil {
		t.Fatal("fixture descendant lost its active node")
	}
	settled.Nodes["unfinished"].Status = "failed"
	if err := api.PutRun(settled); err != nil {
		t.Fatal(err)
	}
	parent, found := api.RunState(root.ID)
	if !found || parent.Nodes["build"] == nil {
		t.Fatal("fixture legacy parent lost its node state")
	}
	parent.Nodes["build"].ChildRunID = "unindexed-legacy-child"
	if err := api.PutRun(parent); err != nil {
		t.Fatal(err)
	}
	if _, err := api.CloseExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor); !errors.Is(err, issuestore.ErrIssueCloseBusy) {
		t.Fatalf("unverified legacy child pointer did not block close: %v", err)
	}
	parent, _ = api.RunState(root.ID)
	parent.Nodes["build"].ChildRunID = child.ID
	if err := api.PutRun(parent); err != nil {
		t.Fatal(err)
	}
	if _, err := issues.PatchIssue(issue.ID, func(issue *domain.Issue) error {
		issue.LatestTaskID = "unverifiable-legacy-task"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := api.CloseExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor); !errors.Is(err, issuestore.ErrIssueCloseBusy) {
		t.Fatalf("missing outcome for an older Task was treated as settled: %v", err)
	}
	if _, err := issues.PatchIssue(issue.ID, func(issue *domain.Issue) error {
		issue.LatestTaskID = root.ExecutionContext.TaskID
		issue.Clarification.Status = "analyzing"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := api.CloseExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor); !errors.Is(err, issuestore.ErrIssueCloseBusy) {
		t.Fatalf("clarification did not block closure: %v", err)
	}
	if _, err := issues.PatchIssue(issue.ID, func(issue *domain.Issue) error {
		issue.Clarification.Status = ""
		issue.Status, issue.CloseSource, issue.Source = "closed", "external", "tapd"
		issue.ExternalRef = &domain.ExternalRef{Source: "tapd", ExternalState: "已关闭"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	external, _ := issues.Issue(issue.ID)
	if state, err := api.IssueClosureState(f.ctx, external); err != nil || state.CanClose || state.CanReopen {
		t.Fatalf("tracker-closed Issue publishes unsupported actions: %+v %v", state, err)
	}
	if _, err := api.ReopenExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor); !errors.Is(err, issuestore.ErrIssueReopenTracker) {
		t.Fatalf("platform reopened a tracker-closed issue: %v", err)
	}
}

func TestMongoIssueClosurePreservesAuditAndChecksCurrentScope(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	actor := issuestore.ClosureActor{ID: intent.ActorID, Name: "writer"}
	original, found := issues.Issue(intent.IssueID)
	if !found {
		t.Fatal("fixture issue is missing")
	}
	if state, err := peer.IssueClosureState(f.ctx, original); err != nil || !state.CanClose || state.CanReopen {
		t.Fatalf("unstarted issue did not offer closure: %+v %v", state, err)
	}
	if _, err := api.ReopenExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor); !errors.Is(err, issuestore.ErrIssueReopenUnavailable) {
		t.Fatalf("an open issue accepted reopen: %v", err)
	}
	if _, err := api.CloseExecutionIssue(f.ctx, "missing-issue", intent.ProjectID, actor); !errors.Is(err, issuestore.ErrIssueNotFound) {
		t.Fatalf("missing issue did not return not found: %v", err)
	}
	if _, err := peer.CloseExecutionIssue(f.ctx, intent.IssueID, "stale-project", actor); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("closure accepted stale project scope: %v", err)
	}

	closed, err := api.CloseExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor)
	if err != nil || closed.Status != "closed" || closed.CloseSource != "manual" || closed.AutomationState != "ignored" ||
		len(closed.Operations) != len(original.Operations)+1 {
		t.Fatalf("closure did not persist its state and one audit event: %+v %v", closed, err)
	}
	closeEvent := closed.Operations[len(closed.Operations)-1]
	if closeEvent.Action != "close" || closeEvent.ActorUserID != actor.ID || closeEvent.Actor != actor.Name || closeEvent.At.IsZero() {
		t.Fatalf("closure audit attribution is incomplete: %+v", closeEvent)
	}
	if state, err := peer.IssueClosureState(f.ctx, closed); err != nil || state.CanClose || !state.CanReopen {
		t.Fatalf("manually closed issue did not offer reopen: %+v %v", state, err)
	}
	replay, err := peer.CloseExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor)
	if err != nil || !slices.Equal(replay.Operations, closed.Operations) {
		t.Fatalf("replayed close changed the audit trail: %v", err)
	}

	if _, err := issues.PatchIssue(intent.IssueID, func(issue *domain.Issue) error {
		issue.DeliveryState = "merged"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	f.projectRole(t, intent.ProjectID, intent.ActorID, domain.ProjectRoleViewer)
	if _, err := peer.ReopenExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor); !errors.Is(err, issuestore.ErrIssueEditForbidden) {
		t.Fatalf("revoked writer reopened the issue: %v", err)
	}
	f.projectRole(t, intent.ProjectID, intent.ActorID, domain.ProjectRoleMember)
	if _, err := peer.ReopenExecutionIssue(f.ctx, intent.IssueID, intent.ProjectID, actor); err != nil {
		t.Fatal(err)
	}
	reopened, found := issues.Issue(intent.IssueID)
	if !found || reopened.Status != "todo" || reopened.CloseSource != "" || reopened.AutomationState != "eligible" ||
		reopened.DeliveryState != "reopened" || reopened.DeliveryUpdatedAt.IsZero() || len(reopened.Operations) != len(closed.Operations)+1 ||
		!slices.Equal(reopened.Operations[:len(closed.Operations)], closed.Operations) {
		t.Fatalf("reopen failed to preserve original closure or unlock delivery: %+v", reopened)
	}
	reopenEvent := reopened.Operations[len(reopened.Operations)-1]
	if reopenEvent.Action != "reopen" || reopenEvent.ActorUserID != actor.ID || reopenEvent.Actor != actor.Name || reopenEvent.At.Before(closeEvent.At) {
		t.Fatalf("reopen audit attribution is incomplete: %+v", reopenEvent)
	}
}

func storeLegacyClosureRun(t *testing.T, ctx context.Context, runs *RunsRepo, run domain.Run) {
	t.Helper()
	_, err := transaction(ctx, runs.db.Client(), func(ctx context.Context) (struct{}, error) {
		return struct{}{}, runs.insertRun(ctx, run, "")
	})
	if err != nil {
		t.Fatal(err)
	}
}
