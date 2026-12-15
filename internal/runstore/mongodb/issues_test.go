// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoExecutionIssueScopeFollowsCoreWrites(t *testing.T) {
	ctx, runs := testRepo(t, nil)
	projects, err := OpenProjectsRepo(ctx, runs.db)
	if err != nil {
		t.Fatal(err)
	}
	issues, err := OpenIssuesRepo(ctx, runs.db)
	if err != nil {
		t.Fatal(err)
	}
	const projectID = "issue-scope-project"
	const destination = "issue-destination"
	if err := projects.PutProject(domain.Project{ID: projectID, OwnerID: 48, WorkflowID: "project-requirements"}); err != nil {
		t.Fatal(err)
	}
	if err := issues.PutIssue(domain.Issue{ID: "first-issue", ProjectID: projectID, Number: 40, Status: "todo", Title: "Fixture issue"}); err != nil {
		t.Fatal(err)
	}
	initial, found := issues.Issue("first-issue")
	if !found || initial.AssigneeUserID != 48 || initial.WorkflowID != "project-requirements" || initial.CreatedAt.IsZero() || initial.Number != 40 {
		t.Fatalf("issue defaults were not persisted: %+v", initial)
	}
	const writers = 8
	var group sync.WaitGroup
	results := make(chan error, writers)
	for n := range writers {
		group.Go(func() {
			id := fmt.Sprintf("numbered-issue-%d", n)
			results <- issues.PutIssue(domain.Issue{ID: id, ProjectID: projectID, Status: "todo"})
		})
	}
	group.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	var got []int
	for _, issue := range issues.Issues() {
		got = append(got, issue.Number)
	}
	if !slices.Equal(got, []int{48, 47, 46, 45, 44, 43, 42, 41, 40}) {
		t.Fatalf("same-project numbers were duplicated or reordered: %v", got)
	}
	abort := errors.New("declined issue patch")
	if _, err := issues.PatchIssue(initial.ID, func(issue *domain.Issue) error {
		issue.ProjectID = destination
		return abort
	}); !errors.Is(err, abort) {
		t.Fatalf("patch did not return its rejection: %v", err)
	}
	if projectIDAfterAbort, err := issues.IssueProjectID(initial.ID); err != nil || projectIDAfterAbort != projectID {
		t.Fatalf("aborted patch changed scope: %q %v", projectIDAfterAbort, err)
	}
	if _, err := issues.PatchIssue("missing", func(*domain.Issue) error { return nil }); !errors.Is(err, issuestore.ErrIssueNotFound) {
		t.Fatalf("missing issue patch: %v", err)
	}
	moved, err := issues.PatchIssue(initial.ID, func(issue *domain.Issue) error {
		issue.ProjectID = destination
		issue.Status = "done"
		return nil
	})
	if err != nil || moved.ProjectID != destination || !moved.CreatedAt.Equal(initial.CreatedAt) || moved.CompletedAt.IsZero() || moved.AutomationState != "ignored" {
		t.Fatalf("issue move or terminal lifecycle did not commit: %+v %v", moved, err)
	}
	readable, err := issues.IssueProjectIDs([]string{initial.ID, initial.ID, "numbered-issue-1", "missing"})
	if err != nil || len(readable) != 2 || readable[initial.ID] != destination || readable["numbered-issue-1"] != projectID {
		t.Fatalf("issue scope disagrees with the actual records: %+v %v", readable, err)
	}
	staleSync := moved
	staleSync.ProjectID, staleSync.Status = projectID, "todo"
	if app, ok := apperr.As(issues.PutSyncedIssue(staleSync)); !ok || app.Kind != apperr.Conflict {
		t.Fatal("a tracker sync silently moved an issue between projects")
	}
	staleSync.ProjectID = destination
	if err := issues.PutSyncedIssue(staleSync); err != nil {
		t.Fatal(err)
	}
	if saved, ok := issues.Issue(initial.ID); !ok || saved.ProjectID != destination || saved.Status != "done" || !saved.CompletedAt.Equal(moved.CompletedAt) {
		t.Fatalf("tracker sync reset local completion: %+v", saved)
	}
	if err := issues.PutIssue(domain.Issue{ID: "next-destination-issue", ProjectID: destination}); err != nil {
		t.Fatal(err)
	}
	if saved, ok := issues.Issue("next-destination-issue"); !ok || saved.Number != 41 {
		t.Fatalf("issue move did not advance the destination number: %+v", saved)
	}
}

func TestMongoExecutionIssueProjectScopedList(t *testing.T) {
	ctx, runs := testRepo(t, nil)
	issues, err := OpenIssuesRepo(ctx, runs.db)
	if err != nil {
		t.Fatal(err)
	}
	var docs []issueDoc
	add := func(id, project string, number int) {
		t.Helper()
		payload, err := json.Marshal(domain.Issue{ID: id, ProjectID: project, Number: number})
		if err != nil {
			t.Fatal(err)
		}
		docs = append(docs, issueDoc{ID: id, ProjectID: project, Number: number, Payload: payload, AssigneeUserID: 42, Deleting: id == "pending"})
	}
	add("foreign", "b", 1)
	add("pending", "a", 1)
	add("first", "a", 1)
	add("projectless", "", 1)
	// Cross MongoDB's default first batch and exercise the ID tie-breaker.
	var ordered []string
	for n := 110; n >= 2; n-- {
		id := fmt.Sprintf("issue-%d", n)
		add(id, "a", n)
		ordered = append(ordered, id)
	}
	ordered = append(ordered, "first", "pending")
	entries := runs.db.Collection(issueEntries)
	if _, err := entries.InsertMany(ctx, docs); err != nil {
		t.Fatal(err)
	}
	check := func(projects, want []string) {
		t.Helper()
		got, err := issues.ListIssuesForProjects(ctx, projects)
		if err != nil || got == nil || len(got) != len(want) {
			t.Fatalf("projects %v returned %d rows, want %d: %v", projects, len(got), len(want), err)
		}
		for i, issue := range got {
			if issue.ID != want[i] || issue.AssigneeUserID != 42 {
				t.Fatalf("projects %v row %d: got %q assignee %d, want %q assignee 42", projects, i, issue.ID, issue.AssigneeUserID, want[i])
			}
		}
	}
	check(nil, slices.Concat([]string{"projectless"}, ordered, []string{"foreign"}))
	check([]string{}, nil)
	check([]string{"missing"}, nil)
	check([]string{""}, []string{"projectless"})
	check([]string{"b", "a", "a"}, slices.Concat(ordered, []string{"foreign"}))
	if _, err := entries.UpdateOne(ctx, idFilter("foreign"), bson.M{"$set": bson.M{"number": 2}}); err != nil {
		t.Fatal(err)
	}
	check([]string{"a", ""}, slices.Concat([]string{"projectless"}, ordered))
	for _, projects := range [][]string{nil, {"a", "b"}} {
		if got, err := issues.ListIssuesForProjects(ctx, projects); err == nil || got != nil {
			t.Fatalf("inconsistent issue scope returned %d partial rows, err=%v", len(got), err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := issues.ListIssuesForProjects(canceled, []string{"a"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled issue query: %v", err)
	}
}
