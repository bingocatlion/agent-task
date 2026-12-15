// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoExecutionRunAccessUsesOnlyScopeFields(t *testing.T) {
	var monitoring atomic.Bool
	var runQueries, issueQueries, unsafeQueries atomic.Int32
	ctx, runs := testRepo(t, &event.CommandMonitor{Started: func(_ context.Context, command *event.CommandStartedEvent) {
		if !monitoring.Load() || command.CommandName != "find" {
			return
		}
		collection, _ := command.Command.Lookup("find").StringValueOK()
		var expectedIndex string
		switch collection {
		case runSnapshots:
			runQueries.Add(1)
			expectedIndex = runAccessIndex
		case issueEntries:
			issueQueries.Add(1)
			expectedIndex = issueScopeIndex
		default:
			unsafeQueries.Add(1)
			return
		}
		projection, ok := command.Command.Lookup("projection").DocumentOK()
		hint, _ := command.Command.Lookup("hint").StringValueOK()
		if !ok || hint != expectedIndex || projection.Lookup("payload").Type != 0 {
			unsafeQueries.Add(1)
		}
	}})
	issues, err := OpenIssuesRepo(ctx, runs.db)
	if err != nil {
		t.Fatal(err)
	}
	if err := issues.PutIssue(domain.Issue{ID: "scope-issue", ProjectID: "issue-project"}); err != nil {
		t.Fatal(err)
	}
	direct := fixtureRun("direct-project", "direct-run")
	direct.ExecutionContext.IssueID = "scope-issue"
	if _, fresh, err := runs.createDispatchedRunWithPolicy(ctx, direct, fixtureDispatch("direct-project", direct.ID), fixturePolicy("platform", 0)); err != nil || !fresh {
		t.Fatalf("create scoped run: fresh=%t error=%v", fresh, err)
	}
	seedAccessRun(t, ctx, runs, "legacy-run", "", "scope-issue")
	seedAccessRun(t, ctx, runs, "personal-run", domain.RunKindWorkspace, "scope-issue")
	seedAccessRun(t, ctx, runs, "dangling-run", "", "missing-issue")
	monitoring.Store(true)
	check := func(id, project string, personal bool) {
		t.Helper()
		access, found, err := runs.RunAccess(id)
		if err != nil || !found || access.ID != id || access.ProjectID != project || access.PersonalWorkspace != personal || access.ResponsibleUserID != 12 {
			t.Fatalf("run %q returned unexpected access %+v found=%v err=%v", id, access, found, err)
		}
	}
	check("direct-run", "direct-project", false)
	check("personal-run", "", true)
	if issueQueries.Load() != 0 || runQueries.Load() != 2 {
		t.Fatalf("direct and personal scope should use one run query each, got runs=%d issues=%d", runQueries.Load(), issueQueries.Load())
	}
	check("legacy-run", "issue-project", false)
	check("dangling-run", "", false)
	if _, found, err := runs.RunAccess("absent-run"); found || err != nil {
		t.Fatalf("unknown run was not an ordinary miss: found=%t error=%v", found, err)
	}
	projects, err := runs.RunProjectIDs([]string{"legacy-run", "personal-run", "direct-run", "absent-run", "legacy-run"})
	if err != nil || len(projects) != 3 || projects["legacy-run"] != "issue-project" || projects["personal-run"] != "" || projects["direct-run"] != "direct-project" {
		t.Fatalf("unexpected batch scopes: %v error=%v", projects, err)
	}
	monitoring.Store(false)
	if issueQueries.Load() == 0 || unsafeQueries.Load() != 0 {
		t.Fatalf("access scope reads bypassed their indexed projection: issues=%d unsafe=%d", issueQueries.Load(), unsafeQueries.Load())
	}
	unset := bson.D{{Key: "$unset", Value: bson.D{{Key: "project_id", Value: ""}}}}
	if _, err := runs.db.Collection(issueEntries).UpdateOne(ctx, idFilter("scope-issue"), unset); err != nil {
		t.Fatal(err)
	}
	if _, found, err := runs.RunAccess("legacy-run"); found || err == nil {
		t.Fatal("invalid issue scope was interpreted as an unrestricted missing issue")
	}
	check("direct-run", "direct-project", false)
	check("personal-run", "", true)
	corrupt := bson.D{{Key: "$unset", Value: bson.D{{Key: "access.kind", Value: ""}}}}
	if _, err := runs.db.Collection(runSnapshots).UpdateOne(ctx, idFilter("personal-run"), corrupt); err != nil {
		t.Fatal(err)
	}
	if _, found, err := runs.RunAccess("personal-run"); found || err == nil {
		t.Fatal("missing workspace kind was interpreted as an ordinary unscoped run")
	}
	if err := runs.db.Collection(runSnapshots).Indexes().DropOne(ctx, runAccessIndex); err != nil {
		t.Fatal(err)
	}
	if _, found, err := runs.RunAccess("direct-run"); found || err == nil {
		t.Fatal("failed indexed lookup was interpreted as a missing run")
	}
}

func TestMongoExecutionRunIssueFallbackSharesSnapshot(t *testing.T) {
	entered, resume := make(chan struct{}), make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(resume) })
	var armed atomic.Bool
	ctx, runs := testRepo(t, &event.CommandMonitor{Started: func(ctx context.Context, command *event.CommandStartedEvent) {
		collection, _ := command.Command.Lookup("find").StringValueOK()
		if command.CommandName != "find" || collection != issueEntries || !armed.Swap(false) {
			return
		}
		close(entered)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}})
	issues, err := OpenIssuesRepo(ctx, runs.db)
	if err != nil {
		t.Fatal(err)
	}
	if err := issues.PutIssue(domain.Issue{ID: "moving-issue", ProjectID: "original-project"}); err != nil {
		t.Fatal(err)
	}
	if err := issues.PutIssue(domain.Issue{ID: "replacement-issue", ProjectID: "replacement-project"}); err != nil {
		t.Fatal(err)
	}
	seedAccessRun(t, ctx, runs, "run-with-issue", "", "moving-issue")
	armed.Store(true)
	type outcome struct {
		scopes map[string]runstore.Access
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		scopes, err := runs.RunAccesses([]string{"run-with-issue"})
		done <- outcome{scopes, err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("issue-scope query never reached barrier")
	}
	if _, err := issues.PatchIssue("moving-issue", func(issue *domain.Issue) error {
		issue.ProjectID = "moved-project"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	release.Do(func() { close(resume) })
	select {
	case got := <-done:
		if got.err != nil || got.scopes["run-with-issue"].ProjectID != "original-project" {
			t.Fatalf("fallback mixed snapshots: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("access query did not finish")
	}
	if access, found, err := runs.RunAccess("run-with-issue"); err != nil || !found || access.ProjectID != "moved-project" {
		t.Fatalf("fresh read did not observe the moved issue: %+v found=%t error=%v", access, found, err)
	}
	run, err := runs.RunWithNodes("run-with-issue")
	if err != nil {
		t.Fatal(err)
	}
	// A graph write cannot transfer an existing binding to a different issue.
	originalNumber := run.ExecutionContext.IssueNumber
	run.ExecutionContext.IssueID = "replacement-issue"
	run.ExecutionContext.IssueNumber = originalNumber + 1
	if err := runs.PutRun(run); err != nil {
		t.Fatal(err)
	}
	stored, err := runs.RunWithNodes(run.ID)
	if err != nil || stored.ExecutionContext.IssueID != "moving-issue" || stored.ExecutionContext.IssueNumber != originalNumber {
		t.Fatalf("graph write changed the bound issue: %+v error=%v", stored.ExecutionContext, err)
	}
	if access, found, err := runs.RunAccess(run.ID); err != nil || !found || access.ProjectID != "moved-project" {
		t.Fatalf("graph write transferred access: %+v found=%t error=%v", access, found, err)
	}
}

func TestMongoExecutionRunIssueFallbackFirstBinding(t *testing.T) {
	ctx, runs := testRepo(t, nil)
	issues, err := OpenIssuesRepo(ctx, runs.db)
	if err != nil {
		t.Fatal(err)
	}
	for _, issue := range []domain.Issue{
		{ID: "closed-issue", ProjectID: "closed-project", Status: "closed", CloseSource: "manual"},
		{ID: "open-issue", ProjectID: "open-project", Status: "todo"},
	} {
		if err := issues.PutIssue(issue); err != nil {
			t.Fatal(err)
		}
	}
	seedAccessRun(t, ctx, runs, "unbound-run", "", "")
	run, err := runs.RunWithNodes("unbound-run")
	if err != nil {
		t.Fatal(err)
	}
	run.ExecutionContext.IssueID = "closed-issue"
	if err := runs.PutRun(run); !errors.Is(err, runstore.ErrRunDispatchClosed) {
		t.Fatalf("expected closed issue guard, got %v", err)
	}
	if access, found, err := runs.RunAccess(run.ID); err != nil || !found || access.ProjectID != "" {
		t.Fatalf("rejected binding changed access: %+v found=%t error=%v", access, found, err)
	}
	run.ExecutionContext.IssueID = "open-issue"
	if err := runs.PutRun(run); err != nil {
		t.Fatal(err)
	}
	if access, found, err := runs.RunAccess(run.ID); err != nil || !found || access.ProjectID != "open-project" {
		t.Fatalf("first binding left access projection stale: %+v found=%t error=%v", access, found, err)
	}
}

func TestMongoExecutionRunAccessV7ResumesBackfill(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const previousVersion = 6
	if err := installMigrations(ctx, db, plans[:previousVersion]); err != nil {
		t.Fatal(err)
	}
	prior, err := readHistory(ctx, db, plans)
	if err != nil || len(prior) != previousVersion {
		t.Fatalf("read v6 audit: versions=%d error=%v", len(prior), err)
	}
	legacy := &RunsRepo{db: db}
	seedAccessRun(t, ctx, legacy, "legacy-snapshot", domain.RunKindWorkspace, "possible-legacy-issue")
	collection := db.Collection(runSnapshots)
	var original runSnapshot
	if err := collection.FindOne(ctx, idFilter("legacy-snapshot")).Decode(&original); err != nil {
		t.Fatal(err)
	}
	broken := bson.D{
		{Key: "$unset", Value: bson.D{{Key: "access", Value: ""}}},
		{Key: "$set", Value: bson.D{{Key: "payload", Value: []byte("malformed legacy JSON")}}},
	}
	if _, err := collection.UpdateOne(ctx, idFilter(original.ID), broken); err != nil {
		t.Fatal(err)
	}
	if err := InstallDispatchCatalog(ctx, db); err == nil {
		t.Fatal("v7 published an unreadable v6 snapshot")
	}
	if _, err := OpenRunsRepo(ctx, db); err == nil {
		t.Fatal("runtime opened a partially upgraded catalog")
	}
	failed, err := readHistory(ctx, db, plans)
	if err != nil || !slices.Equal(prior, failed) {
		t.Fatalf("failed migration changed history: versions=%d error=%v", len(failed), err)
	}
	if _, err := collection.UpdateOne(ctx, idFilter(original.ID), setFields(bson.D{{Key: "payload", Value: original.Payload}})); err != nil {
		t.Fatal(err)
	}
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	runs, err := OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if access, found, err := runs.RunAccess(original.ID); err != nil || !found || !access.PersonalWorkspace || access.ProjectID != "" || access.ResponsibleUserID != 12 {
		t.Fatalf("backfilled access lost private workspace rules: %+v found=%t error=%v", access, found, err)
	}
	var migrated runSnapshot
	if err := collection.FindOne(ctx, idFilter(original.ID)).Decode(&migrated); err != nil || !bytes.Equal(original.Payload, migrated.Payload) {
		t.Fatalf("migration modified historical payload: %v", err)
	}
	upgraded, err := readHistory(ctx, db, plans)
	if err != nil || len(upgraded) != len(plans) || !slices.Equal(prior, upgraded[:previousVersion]) {
		t.Fatalf("successful backfill changed prior audit: versions=%d error=%v", len(upgraded), err)
	}
	accessRecord, accessPlan := upgraded[previousVersion], plans[previousVersion].record
	if accessRecord.Version != 7 || accessRecord.Filename != accessPlan.Filename || accessRecord.SHA256 != accessPlan.SHA256 || accessRecord.AppliedAt.IsZero() {
		t.Fatalf("missing v7 access migration receipt after recovery: %+v", accessRecord)
	}
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	replayed, err := readHistory(ctx, db, plans)
	if err != nil || !slices.Equal(upgraded, replayed) {
		t.Fatalf("repeated install changed the v7 audit: %v", err)
	}
}

func seedAccessRun(t *testing.T, ctx context.Context, runs *RunsRepo, id, kind, issueID string) {
	t.Helper()
	run := fixtureRun("", id)
	run.Kind, run.ExecutionContext.IssueID = kind, issueID
	if err := runs.insertRun(ctx, run, runstore.PlatformAdmissionBucketKey); err != nil {
		t.Fatalf("seed pre-dispatch run %q: %v", id, err)
	}
}
