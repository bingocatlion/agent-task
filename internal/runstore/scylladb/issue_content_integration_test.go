// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/accountstore"
	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

const issueProjectA, issueProjectB = "issue-project-a", "issue-project-b"

func testScyllaIssues(t *testing.T) (context.Context, *IssuesRepo, *IssuesRepo, int64) {
	t.Helper()
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	open := func(conn *gocql.Session) *IssuesRepo {
		accounts, err := OpenAccountsRepo(ctx, conn, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		projects, err := OpenProjectsRepo(ctx, conn, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		repo, err := OpenIssuesRepo(ctx, conn, keyspace, projects, accounts)
		if err != nil {
			t.Fatal(err)
		}
		return repo
	}
	first, second := open(session), open(peer)
	owner, _, err := first.accounts.RegisterLocalAccount("issues-owner", "disposable-fixture-password", accountstore.SignupPolicy{AllowBootstrap: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, projectID := range []string{issueProjectA, issueProjectB} {
		if err := first.projects.PutProject(domain.Project{ID: projectID, Name: projectID, OwnerID: owner.ID, WorkflowID: "project-default"}); err != nil {
			t.Fatal(err)
		}
	}
	return ctx, first, second, owner.ID
}

func TestScyllaExecutionWorkflowReferencesIncludeSecondaryOpenBindings(t *testing.T) {
	ctx, first, peer, _ := testScyllaIssues(t)
	const workflow = "reference-loop"
	for _, issue := range []domain.Issue{
		{ID: "primary", ProjectID: issueProjectA, Title: "Primary", WorkflowID: workflow},
		{ID: "secondary", ProjectID: issueProjectB, Title: "Secondary", WorkflowID: "other-loop",
			SOPBindings: []domain.IssueSOPBinding{{WorkflowID: "other-loop"}, {WorkflowID: workflow}}},
		{ID: "closed-reference", ProjectID: issueProjectA, Title: "Closed", Status: "closed", WorkflowID: workflow},
		{ID: "unrelated", ProjectID: issueProjectA, Title: "Unrelated", WorkflowID: "other-loop"},
	} {
		if err := first.PutIssueForScope(ctx, issue, "", false); err != nil {
			t.Fatal(err)
		}
	}
	ids, err := peer.OpenWorkflowIssueIDs(ctx, workflow)
	if err != nil || !slices.Equal(ids, []string{"primary", "secondary"}) {
		t.Fatalf("expected only open primary and alternate bindings, got %v, %v", ids, err)
	}
	ids, err = peer.OpenWorkflowIssueIDs(ctx, "closed-reference")
	if err != nil || len(ids) != 0 {
		t.Fatalf("expected no match for an unused workflow, got %v, %v", ids, err)
	}
}

func TestScyllaExecutionIssueContentScopesCommentsAgainstConcurrentMove(t *testing.T) {
	ctx, first, second, owner := testScyllaIssues(t)
	issue := domain.Issue{ID: "moved-issue", ProjectID: issueProjectA, Title: "original title", Status: "backlog"}
	if err := first.PutIssueForScope(ctx, issue, "", false); err != nil {
		t.Fatal(err)
	}
	before, ok := second.Issue(issue.ID)
	if !ok || before.Number != 1 || before.AssigneeUserID != owner || before.WorkflowID != "project-default" {
		t.Fatalf("record did not inherit project defaults: %+v", before)
	}
	if user, err := second.ResponsibleUser(issue); err != nil || user.ID != owner {
		t.Fatalf("project fallback responsible identity: %v", err)
	}
	note := domain.IssueComment{ID: "first-comment", IssueID: issue.ID, AuthorID: "member", AuthorType: "user", Body: "old scope comment"}
	if err := second.PutCommentForScope(ctx, note, issueProjectA); err != nil {
		t.Fatal(err)
	}
	old, ok, err := first.issueRecord(ctx, issue.ID, 0)
	if err != nil || !ok {
		t.Fatalf("capture old comment revision: %t, %v", ok, err)
	}
	moved := before
	moved.ProjectID = issueProjectB
	if err := second.PutIssueForScope(ctx, moved, issueProjectA, true); err != nil {
		t.Fatal(err)
	}
	stale := note
	stale.ID, stale.Body, stale.CreatedAt = "stale-comment", "must not publish", old.now
	payload, err := json.Marshal(stale)
	if err != nil {
		t.Fatal(err)
	}
	if applied, err := first.commitIssueComment(ctx, old, stale, payload); err != nil || applied {
		t.Fatalf("stale exact revision wrote comment into a moved issue: %t, %v", applied, err)
	}
	if err := first.PutCommentForScope(ctx, stale, issueProjectA); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("scoped write failed open after move: %v", err)
	}
	if _, _, err := first.IssueContentForScope(ctx, issue.ID, issueProjectA); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("stale reader could see moved issue content: %v", err)
	}
	_, comments, err := first.IssueContentForScope(ctx, issue.ID, issueProjectB)
	if err != nil || len(comments) != 1 || comments[0].ID != note.ID || comments[0].Body != note.Body {
		t.Fatalf("issue move lost or exposed the wrong note: %+v, %v", comments, err)
	}
	if rows, err := first.ListIssuesForProjects(ctx, []string{issueProjectA}); err != nil || len(rows) != 0 {
		t.Fatalf("stale issue index authorized an old project: %+v, %v", rows, err)
	}
	if rows, err := first.ListIssuesForProjects(ctx, []string{issueProjectB, issueProjectB}); err != nil || len(rows) != 1 || rows[0].ID != issue.ID {
		t.Fatalf("current issue is missing or duplicated in the project index: %+v, %v", rows, err)
	}
	scopes, err := first.IssueProjectIDs([]string{issue.ID, "unknown-issue"})
	if err != nil || len(scopes) != 1 || scopes[issue.ID] != issueProjectB {
		t.Fatalf("wrong authoritative issue scope: %v, %v", scopes, err)
	}
	if err := first.PutIssue(domain.Issue{ID: "issue-two", ProjectID: issueProjectB, Title: "next"}); err != nil {
		t.Fatal(err)
	}
	if next, ok := second.Issue("issue-two"); !ok || next.Number <= before.Number {
		t.Fatal("number allocator missed the existing issue moved into the project")
	}
	note.IssueID = "issue-two"
	if err := second.PutCommentForScope(ctx, note, issueProjectB); err == nil {
		t.Fatal("globally used comment ID was silently assigned to another issue")
	} else if conflict, ok := apperr.As(err); !ok || conflict.Kind != apperr.Conflict {
		t.Fatalf("unexpected comment identifier conflict: %v", err)
	}
}

func TestScyllaExecutionIssueContentPublishesImageSetAtomically(t *testing.T) {
	ctx, first, second, _ := testScyllaIssues(t)
	const imageID, otherImageID = "image-one", "image-two"
	png := []byte("\x89PNG\r\n\x1a\n")
	images := []issuestore.Image{{ID: imageID, Name: "a.png", MediaType: "image/png", Data: append(bytes.Clone(png), 'a')},
		{ID: otherImageID, Name: "b.png", MediaType: "image/png", Data: append(bytes.Clone(png), 'b')}}
	references, err := validateIssueImages(images)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	issue := domain.Issue{ID: "staging-issue", ProjectID: issueProjectA, Title: "images"}
	if err := first.stageIssueCandidates(ctx, issue.ID, issue.ProjectID); err != nil {
		t.Fatal(err)
	}
	if err := first.stageIssueImages(ctx, snapshot, images[:1]); err != nil {
		t.Fatal(err)
	}
	if candidates, err := second.ListIssues(ctx, issue.ProjectID); err != nil || len(candidates) != 0 {
		t.Fatalf("unpublished routing hint became a readable issue: %+v, %v", candidates, err)
	}
	if _, err := second.IssueImageForScope(ctx, issue.ID, issue.ProjectID, imageID); !errors.Is(err, issuestore.ErrImageNotFound) {
		t.Fatalf("partial staged image was externally visible: %v", err)
	}
	if err := first.stageIssueImages(ctx, snapshot, images); err != nil {
		t.Fatal(err)
	}
	manifest, err := json.Marshal(issueImageManifest{Snapshot: snapshot, Images: references})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.writeIssue(ctx, issue, &issueWriteScope{}, manifest, nil); err != nil {
		t.Fatal(err)
	}
	meta, comments, err := second.IssueContentForScope(ctx, issue.ID, issue.ProjectID)
	if err != nil || len(meta) != 2 || meta[0].ID != imageID || meta[1].ID != otherImageID ||
		len(meta[0].Data) != 0 || len(meta[1].Data) != 0 || len(comments) != 0 {
		t.Fatalf("atomic manifest metadata differs from the staged image set: %v, %v", meta, err)
	}
	legacyMeta, err := second.IssueImages(issue.ID)
	if err != nil || !reflect.DeepEqual(legacyMeta, meta) {
		t.Fatalf("legacy Issue image metadata differed from the selected snapshot: %v", err)
	}
	updateManifest := "UPDATE " + first.authority + " SET images=? WHERE issue_id=? AND kind=0 AND entry_id=''"
	if err := first.query(ctx, updateManifest, []byte("{"), issue.ID).DefaultTimestamp(false).Exec(); err != nil {
		t.Fatal(err)
	}
	if invalid, err := second.IssueImages(issue.ID); err == nil || invalid != nil {
		t.Fatalf("legacy metadata returned a partial image list from an unreadable manifest: %v", err)
	}
	if err := first.query(ctx, updateManifest, manifest, issue.ID).DefaultTimestamp(false).Exec(); err != nil {
		t.Fatal(err)
	}
	if image, err := second.IssueImageForScope(ctx, issue.ID, issue.ProjectID, otherImageID); err != nil || !bytes.Equal(image.Data, images[1].Data) {
		t.Fatalf("published image bytes differed: %v", err)
	}
	if _, err := second.IssueImageForScope(ctx, issue.ID, issueProjectB, otherImageID); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("another project accessed image bytes: %v", err)
	}

	largeA, largeB := make([]byte, issuestore.MaxIssueImageBytes), make([]byte, issuestore.MaxIssueImageBytes)
	copy(largeA, png)
	copy(largeB, png)
	largeA[len(largeA)-1], largeB[len(largeB)-1] = 'x', 'y'
	large := []issuestore.Image{{ID: imageID, Name: "large-one.png", MediaType: "image/png", Data: largeA},
		{ID: otherImageID, Name: "large-two.png", MediaType: "image/png", Data: largeB}}
	issue.ID = "issue-image-package-limit"
	if err := first.CreateIssueWithImages(issue, large); err != nil {
		t.Fatalf("accepted 20 MiB input was not supported: %v", err)
	}
	if image, err := second.IssueImageForScope(ctx, issue.ID, issue.ProjectID, otherImageID); err != nil || !bytes.Equal(image.Data, largeB) {
		t.Fatalf("large attachment did not round-trip byte for byte: %v", err)
	}
	if err := second.CreateIssueWithImages(issue, images); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("duplicate issue creation did not protect the original snapshot: %v", err)
	}
	tooManyBytes := append(large, issuestore.Image{ID: "third-image", Name: "small.png", MediaType: "image/png", Data: png})
	issue.ID = "oversized-issue-image-package"
	if err := first.CreateIssueWithImages(issue, tooManyBytes); err == nil {
		t.Fatal("oversized package was accepted")
	}
	if _, found := second.Issue(issue.ID); found {
		t.Fatal("one image published from a rejected package")
	}
}

func TestScyllaExecutionIssueContentPatchRetriesExactRevision(t *testing.T) {
	_, first, second, _ := testScyllaIssues(t)
	issue := domain.Issue{ID: "patched-issue", ProjectID: issueProjectA, Title: "title", Status: "todo"}
	if err := first.PutIssue(issue); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	out := make(chan error, 2)
	for i, repo := range []*IssuesRepo{first, second} {
		go func() {
			<-start
			_, err := repo.PatchIssue(issue.ID, func(current *domain.Issue) error {
				current.Description += []string{"first-note;", "second-note;"}[i]
				return nil
			})
			out <- err
		}()
	}
	close(start)
	for range 2 {
		if err := <-out; err != nil {
			t.Fatal(err)
		}
	}
	current, found := first.Issue(issue.ID)
	if !found || strings.Count(current.Description, "first-note;") != 1 || strings.Count(current.Description, "second-note;") != 1 {
		t.Fatalf("one concurrent patch was lost: %+v", current)
	}
}
