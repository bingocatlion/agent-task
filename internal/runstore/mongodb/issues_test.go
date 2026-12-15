// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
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
