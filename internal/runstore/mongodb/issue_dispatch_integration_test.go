// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoIssueDispatchAtomicallyReplaysOriginalTaskAndRun(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	issue, digest := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	command := IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest}
	type attempt struct {
		result IssueDispatchResult
		err    error
	}
	start := make(chan struct{})
	finished := make(chan attempt, 2)
	for i, store := range []*FixedTargetLifecycle{api, peer} {
		id := []string{"issue-first-candidate", "issue-peer-candidate"}[i]
		draft := issueDispatchRunFixture(issue, intent, id)
		go func() {
			<-start
			result, err := store.CreateIssueDispatchedRun(f.ctx, command, draft)
			finished <- attempt{result, err}
		}()
	}
	close(start)
	first, second := <-finished, <-finished
	for _, got := range []attempt{first, second} {
		if got.err != nil || got.result.Run.ID == "" ||
			got.result.Task.ID != intent.TaskID(issue.WorkflowID) || got.result.Task.RunID != got.result.Run.ID ||
			got.result.Run.ExecutionContext.TaskID != got.result.Task.ID || got.result.Run.ExecutionContext.IssueID != issue.ID {
			t.Fatalf("original task and run were not atomically acknowledged: %+v", got)
		}
	}
	if first.result.Created == second.result.Created || first.result.Run.ID != second.result.Run.ID {
		t.Fatalf("exact intent did not yield one fresh command and one replay: %+v %+v", first, second)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 1)
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 1)
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchKeys), bson.D{}, 1)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 1)
	stored, ok := issues.Issue(issue.ID)
	if !ok || stored.LatestTaskID != first.result.Task.ID || stored.Status != "in_progress" ||
		len(stored.Operations) != 1 || stored.Operations[0].ActorUserID != intent.ActorID {
		t.Fatalf("issue linkage, state and audit were not committed together: %+v", stored)
	}

	_, err := issues.PatchIssue(issue.ID, func(v *domain.Issue) error { v.Title = "Renamed after dispatch"; return nil })
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := peer.LookupIssueDispatch(f.ctx, intent)
	if err != nil || replayed.Created || replayed.Run.ID != first.result.Run.ID || replayed.Task.ID != first.result.Task.ID ||
		!strings.Contains(replayed.Run.Input, issue.Title) || strings.Contains(replayed.Run.Input, "Renamed") {
		t.Fatalf("a later title edit changed the original receipt: %+v %v", replayed, err)
	}

	changed := command
	changed.Fingerprint = digestBytes([]byte("different intent"))
	if _, err := peer.CreateIssueDispatchedRun(f.ctx, changed, domain.Run{}); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("one request key accepted a changed fingerprint: %v", err)
	}
	duplicate := intent
	duplicate.Key = "another-first-request"
	updated, updatedDigest := issueDispatchSourceFixture(t, f.ctx, issues, duplicate)
	if _, err := peer.CreateIssueDispatchedRun(f.ctx, IssueDispatchCommand{DispatchIntent: duplicate, SourceDigest: updatedDigest},
		issueDispatchRunFixture(updated, duplicate, "must-not-create-second-first-run")); !errors.Is(err, ErrIssueDispatchAlreadyStarted) {
		t.Fatalf("another key occupied the original workflow lane: %v", err)
	}

	rerun := intent
	rerun.Key, rerun.Mode = "same-explicit-rerun-intent", "rerun"
	rerun.Fingerprint = digestBytes([]byte("run this lane again"))
	rerunCommand := IssueDispatchCommand{DispatchIntent: rerun, SourceDigest: updatedDigest}
	later, err := peer.CreateIssueDispatchedRun(f.ctx, rerunCommand, issueDispatchRunFixture(updated, rerun, "issue-rerun"))
	if err != nil || !later.Created || later.Task.ID == first.result.Task.ID || later.Run.ID == first.result.Run.ID {
		t.Fatalf("the explicit rerun did not create its own task and run: %+v %v", later, err)
	}
	again, err := api.CreateIssueDispatchedRun(f.ctx, rerunCommand, domain.Run{})
	if err != nil || again.Created || again.Task.ID != later.Task.ID || again.Run.ID != later.Run.ID {
		t.Fatalf("explicit rerun replay did not return its original task: %+v %v", again, err)
	}
	for _, expected := range []struct {
		intent   IssueDispatchIntent
		sequence int64
	}{{intent, 1}, {rerun, 2}} {
		stored, err := f.runs.issueDispatchReceipt(f.ctx, expected.intent)
		if err != nil || stored.IssueSequence != expected.sequence {
			t.Fatalf("dispatch replay or Issue edit lost receipt sequence %d: %v", expected.sequence, err)
		}
	}
	requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 2)
}

func TestMongoIssueDispatchTakeoverRechecksCurrentActorAndProject(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	issue, digest := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	command := IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest}
	draft := issueDispatchRunFixture(issue, intent, "interrupted-issue-dispatch")
	original, err := api.CreateIssueDispatchedRun(f.ctx, command, draft)
	if err != nil || !original.Created {
		t.Fatalf("publish original dispatch: %+v %v", original, err)
	}
	if err := f.runners.MarkRunnerOffline(draft.ExecutionContext.ExecutionRunnerID, time.Now()); err != nil {
		t.Fatal(err)
	}
	if runner, found := f.runners.Runner(draft.ExecutionContext.ExecutionRunnerID); !found || runner.Status != domain.RunnerStatusOffline {
		t.Fatalf("fixture did not disconnect the original Runner: found=%t state=%q", found, runner.Status)
	}
	replays := []struct {
		name string
		call func(IssueDispatchIntent) (IssueDispatchResult, error)
	}{
		{"lookup", func(intent IssueDispatchIntent) (IssueDispatchResult, error) {
			return peer.LookupIssueDispatch(f.ctx, intent)
		}},
		{"retry", func(intent IssueDispatchIntent) (IssueDispatchResult, error) {
			return peer.CreateIssueDispatchedRun(f.ctx, IssueDispatchCommand{DispatchIntent: intent}, domain.Run{})
		}},
	}
	f.projectRole(t, intent.ProjectID, intent.ActorID, domain.ProjectRoleViewer)
	for _, replay := range replays {
		if result, err := replay.call(intent); !errors.Is(err, runstore.ErrRunDispatchForbidden) || result.Run.ID != "" || result.Task.ID != "" {
			t.Fatalf("%s exposed the original receipt after the actor lost write access: %+v %v", replay.name, result, err)
		}
	}
	f.projectRole(t, intent.ProjectID, intent.ActorID, domain.ProjectRoleMember)
	other := intent
	other.ActorID = issue.AssigneeUserID
	for _, replay := range replays {
		if result, err := replay.call(other); !errors.Is(err, runstore.ErrRunDispatchConflict) || result.Run.ID != "" {
			t.Fatalf("%s accepted a different authorized actor for the original dispatch: %+v %v", replay.name, result, err)
		}
		result, err := replay.call(intent)
		if err != nil || result.Created || result.Run.ID != original.Run.ID || result.Task.ID != original.Task.ID ||
			result.Run.ExecutionContext.ExecutionRunnerID != draft.ExecutionContext.ExecutionRunnerID {
			t.Fatalf("%s did not recover the same dispatch after a Runner disconnect: %+v %v", replay.name, result, err)
		}
	}

	const destination = "issue-dispatch-moved-project"
	f.project(t, destination, issue.AssigneeUserID, domain.ProjectMember{UserID: intent.ActorID, Role: domain.ProjectRoleMember})
	if _, err := issues.PatchIssue(issue.ID, func(current *domain.Issue) error {
		current.ProjectID = destination
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, replay := range replays {
		if result, err := replay.call(intent); !errors.Is(err, issuestore.ErrIssueScopeChanged) || result.Run.ID != "" {
			t.Fatalf("%s exposed the source-project receipt after moving the Issue: %+v %v", replay.name, result, err)
		}
	}
	if history, err := peer.IssueDispatchRuns(f.ctx, intent.IssueID, destination); err != nil || len(history) != 0 {
		t.Fatalf("new project received Run history frozen in the previous project: %+v %v", history, err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 1)
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 1)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 1)
}

func TestMongoIssueDispatchReplayRequiresExactRunCommand(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	peer := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	issue, digest := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	command := IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest}
	original, err := api.CreateIssueDispatchedRun(f.ctx, command, issueDispatchRunFixture(issue, intent, "original-run-command"))
	if err != nil || !original.Created {
		t.Fatalf("publish original dispatch: %+v %v", original, err)
	}
	commands := f.runs.db.Collection(dispatchCommands)
	key := idFilter(dispatchID{ProjectID: intent.ProjectID, Key: intent.RunDispatchKey()})
	var stored dispatchCommand
	if err := commands.FindOne(f.ctx, key).Decode(&stored); err != nil {
		t.Fatal(err)
	}
	for _, mismatch := range []struct {
		name   string
		mutate func(dispatchCommand) dispatchCommand
	}{
		{"different_run", func(value dispatchCommand) dispatchCommand {
			value.RunID = "unrelated-run-command"
			return value
		}},
		{"different_fingerprint", func(value dispatchCommand) dispatchCommand {
			value.Fingerprint = digestBytes([]byte("unrelated intent"))
			return value
		}},
	} {
		t.Run(mismatch.name, func(t *testing.T) {
			if _, err := commands.ReplaceOne(f.ctx, key, mismatch.mutate(stored)); err != nil {
				t.Fatal(err)
			}
			result, err := peer.LookupIssueDispatch(f.ctx, intent)
			if err == nil || result.Run.ID != "" || result.Task.ID != "" {
				t.Fatalf("mismatched command was acknowledged: %+v %v", result, err)
			}
		})
	}
	if _, err := commands.DeleteOne(f.ctx, key); err != nil {
		t.Fatal(err)
	}
	if result, err := peer.CreateIssueDispatchedRun(f.ctx, command, issueDispatchRunFixture(issue, intent, "retry-cannot-replace-original")); err == nil || result.Run.ID != "" {
		t.Fatalf("missing command allowed replay to mint a replacement Run: %+v %v", result, err)
	}
	if _, err := commands.InsertOne(f.ctx, stored); err != nil {
		t.Fatal(err)
	}
	recovered, err := peer.LookupIssueDispatch(f.ctx, intent)
	if err != nil || recovered.Created || recovered.Run.ID != original.Run.ID || recovered.Task.ID != original.Task.ID {
		t.Fatalf("restoring the original command did not recover its exact receipt: %+v %v", recovered, err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 1)
	requireCount(t, f.ctx, f.runs.db.Collection(issueDispatchReceipts), bson.D{}, 1)
}

func TestMongoIssueDispatchFencesTitleAuthorityAndRollsBackReceiptFailure(t *testing.T) {
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	issue, digest := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	old := IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest}
	_, err := issues.PatchIssue(issue.ID, func(v *domain.Issue) error { v.Title = "Current authorized title"; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := api.CreateIssueDispatchedRun(f.ctx, old, issueDispatchRunFixture(issue, intent, "stale-title")); !errors.Is(err, ErrIssueDispatchSourceChanged) {
		t.Fatalf("stale title preparation reached the durable dispatch: %v", err)
	}
	current, digest := issueDispatchSourceFixture(t, f.ctx, issues, intent)
	command := IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest}
	f.projectRole(t, intent.ProjectID, intent.ActorID, domain.ProjectRoleViewer)
	fresh := issueDispatchRunFixture(current, intent, "issue-rollback")
	if _, err := api.CreateIssueDispatchedRun(f.ctx, command, fresh); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("a former writer could still publish the issue's title and run: %v", err)
	}
	f.projectRole(t, intent.ProjectID, intent.ActorID, domain.ProjectRoleMember)

	// Force the final Task receipt insert to fail, after the normal Run
	// command and Issue projection have already written inside the transaction.
	poison := issueDispatchReceipt{
		ID:     issueDispatchID{IssueID: "unrelated-issue", Key: "unrelated-intent"},
		TaskID: intent.TaskID(current.WorkflowID), RunID: "unrelated-run",
	}
	receipts := f.runs.db.Collection(issueDispatchReceipts)
	if _, err := receipts.InsertOne(f.ctx, poison); err != nil {
		t.Fatal(err)
	}
	if _, err := api.CreateIssueDispatchedRun(f.ctx, command, fresh); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("could not verify atomic rollback of a failed receipt write: %v", err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{}, 0)
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchCommands), bson.D{}, 0)
	requireCount(t, f.ctx, f.runs.db.Collection(dispatchKeys), bson.D{}, 0)
	requireCount(t, f.ctx, receipts, bson.D{}, 1)
	if after, found := issues.Issue(issue.ID); !found || after.LatestTaskID != "" ||
		after.Status != current.Status || after.Title != current.Title || len(after.Operations) != 0 {
		t.Fatalf("failed dispatch left a task backlink or changed the issue: %+v", after)
	}
	if _, err := receipts.DeleteOne(f.ctx, idFilter(poison.ID)); err != nil {
		t.Fatal(err)
	}
	success, err := api.CreateIssueDispatchedRun(f.ctx, command, fresh)
	if err != nil || !success.Created || success.Run.Input != current.Title {
		t.Fatalf("original intent did not start after the aborted transaction: %+v %v", success, err)
	}
}

func TestMongoIssueDispatchRequiresExplicitV18Upgrade(t *testing.T) {
	ctx, raw := testDatabase(t, nil)
	db := executionDatabase(raw)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 17
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	before, err := readHistory(ctx, db, plans)
	if err != nil || len(before) != prior {
		t.Fatalf("cannot verify v17 history: %v", err)
	}
	issues, runs := IssuesRepo{db: db}, RunsRepo{db: db}
	const project = "previous-issue-project"
	issue := domain.Issue{ID: "previous-issue", ProjectID: project, Title: "Existing issue", WorkflowID: "previous-workflow", AssigneeUserID: 14}
	if err := issues.PutIssue(issue); err != nil {
		t.Fatal(err)
	}
	run := fixtureRun(project, "previous-issue-run")
	run.WorkflowID, run.ExecutionContext.IssueID = issue.WorkflowID, issue.ID
	dispatch := fixtureDispatch(project, "previous-issue-dispatch")
	entry := newDispatchCommand(run, dispatch)
	if _, err := runs.applyDispatch(ctx, entry, nil, func(context.Context) (createDispatchRun, error) {
		return func(ctx context.Context) (domain.Run, error) {
			return run, runs.insertRun(ctx, run, "")
		}, nil
	}); err != nil {
		t.Fatal(err)
	}

	previousIssue := rawIssueDispatchFixture(t, ctx, db.Collection(issueEntries), issue.ID)
	previousRun := rawIssueDispatchFixture(t, ctx, db.Collection(runSnapshots), run.ID)
	if _, audit, err := OpenExecutionStores(ctx, db, nil); err == nil || audit.Version != prior ||
		len(audit.Pending) != schemaVersion-prior || audit.Pending[0].Version != prior+1 || audit.Pending[0].SHA256 != plans[prior].record.SHA256 {
		t.Fatalf("v17 runtime did not require explicit issue-dispatch upgrade: %+v %v", audit, err)
	}
	installed, err := ApplyExecutionCatalog(ctx, db, false)
	if err != nil || installed.Version != schemaVersion || len(installed.History) != schemaVersion {
		t.Fatalf("cannot apply v18: %+v %v", installed, err)
	}
	after, err := readHistory(ctx, db, plans)
	if err != nil || len(after) != schemaVersion || !slices.Equal(before, after[:prior]) || after[prior].AppliedAt.IsZero() {
		t.Fatalf("prior audited history changed: %+v %v", after, err)
	}
	if !slices.Equal(previousIssue, rawIssueDispatchFixture(t, ctx, db.Collection(issueEntries), issue.ID)) ||
		!slices.Equal(previousRun, rawIssueDispatchFixture(t, ctx, db.Collection(runSnapshots), run.ID)) {
		t.Fatal("v18 rewrote existing issue content or run authority")
	}
	replayed, err := runs.RunForDispatch(project, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil || replayed.ID != run.ID {
		t.Fatalf("legacy dispatch receipt did not survive upgrade: %q %v", replayed.ID, err)
	}
	if found, err := runs.issueDispatchHistory(ctx, issue.ID, issue.WorkflowID); err != nil || !found {
		t.Fatalf("legacy issue-linked run is missing from v18 history: %t %v", found, err)
	}
	receipts := db.Collection(issueDispatchReceipts)
	requireCount(t, ctx, receipts, bson.D{}, 0)
	for _, index := range []string{"issue_dispatch_first_workflow_lane", "issue_dispatch_unique_run", "issue_dispatch_unique_task"} {
		physical := physicalMongoExecutionIndex(t, ctx, receipts, index)
		if !physical.Lookup("unique").Boolean() {
			t.Fatalf("MongoDB installed a nonunique %s", index)
		}
	}
}

func newMongoIssueDispatchFixture(t *testing.T) (mongoFixedTargetFixture, *IssuesRepo, *FixedTargetLifecycle, IssueDispatchIntent) {
	t.Helper()
	f := newMongoFixedTargetFixture(t, nil)
	const project, runner, owner, actor = "issue-dispatch-project", "issue-runner", int64(71), int64(72)
	f.project(t, project, owner, domain.ProjectMember{UserID: actor, Role: domain.ProjectRoleMember})
	f.runner(t, runner, owner, 1)
	f.share(t, runner, owner, project)
	issues, err := OpenIssuesRepo(f.ctx, f.runs.db)
	if err != nil {
		t.Fatal(err)
	}
	intent := IssueDispatchIntent{IssueID: "issue-one", ProjectID: project, Key: "first-dispatch", Mode: "primary",
		Fingerprint: digestBytes([]byte("fixture one")), ActorID: actor}
	if err := issues.PutIssue(domain.Issue{ID: intent.IssueID, ProjectID: project, Title: "Original issue input", Status: "todo",
		AssigneeUserID: owner, WorkflowID: "issue-workflow"}); err != nil {
		t.Fatal(err)
	}
	return f, issues, openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{}), intent
}

func issueDispatchSourceFixture(t *testing.T, ctx context.Context, issues *IssuesRepo, intent IssueDispatchIntent) (domain.Issue, string) {
	t.Helper()
	issue, digest, err := issues.IssueDispatchSource(ctx, intent.IssueID, intent.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	return issue, digest
}

func issueDispatchRunFixture(issue domain.Issue, intent IssueDispatchIntent, id string) domain.Run {
	run := fixedTargetRun(id, issue.ProjectID, "issue-runner", issue.AssigneeUserID)
	run.WorkflowID, run.WorkflowSnapshot.ID = issue.WorkflowID, issue.WorkflowID
	run.WorkflowSnapshot.ProjectID = issue.ProjectID
	run.Input = issue.Title
	run.ExecutionContext.IssueID, run.ExecutionContext.IssueNumber = issue.ID, issue.Number
	run.ExecutionContext.TaskID = intent.TaskID(issue.WorkflowID)
	return run
}

func rawIssueDispatchFixture(t *testing.T, ctx context.Context, collection *mongo.Collection, id string) bson.Raw {
	t.Helper()
	row, err := collection.FindOne(ctx, idFilter(id)).Raw()
	if err != nil {
		t.Fatal(err)
	}
	return row
}
