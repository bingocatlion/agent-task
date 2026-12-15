// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoIssueContentImagesCommentsAndProjectScope(t *testing.T) {
	ctx, store := newMongoIssueContent(t)
	accounts, err := OpenAccountsRepo(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := accounts.RefreshIdentity(domain.User{LoginName: "mongo-issue-owner"})
	if err != nil {
		t.Fatal(err)
	}
	member, err := accounts.RefreshIdentity(domain.User{LoginName: "mongo-issue-member"})
	if err != nil {
		t.Fatal(err)
	}
	projects, err := OpenProjectsRepo(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	const project, foreign = "issue-content-first", "issue-content-second"
	for _, p := range []domain.Project{
		{ID: project, OwnerID: owner.ID, Name: "Issue project"}, {ID: foreign, OwnerID: member.ID, Name: "Destination project"},
	} {
		if err := projects.PutProject(p); err != nil {
			t.Fatal(err)
		}
	}
	responsible, err := store.ResponsibleUser(domain.Issue{ProjectID: project})
	if err != nil || responsible.ID != owner.ID {
		t.Fatalf("MongoDB project owner did not resolve as responsible user: %v", err)
	}
	responsible, err = store.ResponsibleUser(domain.Issue{ProjectID: project, AssigneeUserID: member.ID})
	if err != nil || responsible.ID != member.ID {
		t.Fatalf("MongoDB explicit assignee did not override the owner: %v", err)
	}

	// 18 MiB combined exercises an issue whose full attachments cannot fit
	// in a single document or a comfortably bounded publish transaction.
	png := fixtureIssuePNG(9 << 20)
	images := []issuestore.Image{
		{ID: "second-sort-id", Name: "first.png", MediaType: "image/png", Data: png},
		{ID: "first-sort-id", Name: "second.png", MediaType: "image/png", Data: png},
	}
	issue := domain.Issue{ID: "issue-with-mongo-images", ProjectID: project, Title: "Issue with images"}
	if err := store.CreateIssueWithImages(issue, images); err != nil {
		t.Fatal(err)
	}
	metadata, err := store.IssueImages(issue.ID)
	if err != nil || len(metadata) != 2 || metadata[0].ID != images[0].ID || metadata[1].ID != images[1].ID ||
		metadata[0].Data != nil || metadata[0].MediaType != "" {
		t.Fatalf("image list lost upload order or included binary data: %v", err)
	}
	loaded, err := store.IssueImage(issue.ID, images[0].ID)
	if err != nil || loaded.MediaType != "image/png" || !bytes.Equal(loaded.Data, png) {
		t.Fatalf("read retained exact image bytes: %v", err)
	}
	const otherID = "issue-foreign"
	if err := store.PutIssue(domain.Issue{ID: otherID, ProjectID: foreign, Title: "Other issue"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.IssueImage(otherID, images[0].ID); !errors.Is(err, issuestore.ErrImageNotFound) {
		t.Fatalf("unrelated issue could resolve the image: %v", err)
	}
	comment := domain.IssueComment{ID: "comment-in-mongo", IssueID: issue.ID, Body: "First comment"}
	if err := store.PutCommentForScope(ctx, comment, project); err != nil {
		t.Fatal(err)
	}
	if err := store.PutComment(domain.IssueComment{ID: "other-comment", IssueID: issue.ID, Body: "Second comment"}); err != nil {
		t.Fatal(err)
	}
	missing := domain.IssueComment{ID: "orphan-comment", IssueID: "missing-issue", Body: "Missing"}
	if err := store.PutComment(missing); !errors.Is(err, issuestore.ErrIssueNotFound) {
		t.Fatalf("orphaned comment was allowed: %v", err)
	}
	other := comment
	other.IssueID = otherID
	mustMongoProjectError(t, store.PutComment(other), apperr.Conflict)
	comments := store.Comments(issue.ID)
	if len(comments) != 2 || comments[0].Body != "First comment" || comments[1].Body != "Second comment" || comments[0].CreatedAt.IsZero() {
		t.Fatal("comments were not returned in creation order")
	}

	stored, err := store.PatchIssue(issue.ID, func(current *domain.Issue) error {
		current.ProjectID = foreign
		return nil
	})
	if err != nil || stored.ProjectID != foreign {
		t.Fatalf("move issue to another project: %v", err)
	}
	if _, err := store.IssueImageForScope(ctx, issue.ID, project, images[0].ID); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("old project scope could read an image after a move: %v", err)
	}
	if _, _, err := store.IssueContentForScope(ctx, issue.ID, project); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("old project scope could read issue content after a move: %v", err)
	}
	if err := store.PutCommentForScope(ctx, comment, project); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("old project scope could write a comment after a move: %v", err)
	}
	if err := store.PutIssueForScope(ctx, issue, project, true); !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("old project scope could overwrite an issue after a move: %v", err)
	}
	metadata, comments, err = store.IssueContentForScope(ctx, issue.ID, foreign)
	if err != nil || len(metadata) != 2 || len(comments) != 2 {
		t.Fatalf("moving the issue discarded authorized content: %v", err)
	}
}

func TestMongoIssueContentAttachmentPublishFailureRollsBackIssueAndNumber(t *testing.T) {
	ctx, store := newMongoIssueContent(t)
	// Reject the final manifest promotion while allowing staged bytes and
	// their cleanup. This reaches the failure after the transaction wrote
	// the issue header and provisionally allocated its project number.
	configure := func(validator bson.D) {
		t.Helper()
		command := bson.D{{Key: "collMod", Value: assetFileManifests}, {Key: "validator", Value: validator}}
		if err := store.db.RunCommand(ctx, command).Err(); err != nil {
			t.Fatal(err)
		}
	}
	configure(bson.D{{Key: "state", Value: bson.D{{Key: "$ne", Value: assetFilePublished}}}})
	issue := domain.Issue{ID: "issue-rollback", ProjectID: "image-rollback-project", Title: "Atomic issue"}
	images := []issuestore.Image{
		{ID: "attach-one", Name: "one.png", MediaType: "image/png", Data: fixtureIssuePNG(1 << 12)},
		{ID: "attach-two", Name: "two.png", MediaType: "image/png", Data: fixtureIssuePNG(1 << 12)},
	}
	if err := store.CreateIssueWithImages(issue, images); err == nil {
		t.Fatal("issue succeeded despite rejected attachment publication")
	}
	if _, found := store.Issue(issue.ID); found {
		t.Fatal("failed attachment transaction published its issue")
	}
	metadata, err := store.IssueImages(issue.ID)
	if err != nil || len(metadata) != 0 {
		t.Fatalf("failed issue exposed attachments: %v", err)
	}
	if count, err := store.db.Collection(issueCounters).CountDocuments(ctx, idFilter(issue.ProjectID)); err != nil || count != 0 {
		t.Fatalf("failed issue leaked a number allocation: count=%d error=%v", count, err)
	}
	files := AssetsRepo{db: store.db}
	if err := files.sweepAssetFiles(ctx, time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, collection := range []string{assetFileManifests, assetFileChunks} {
		if count, err := store.db.Collection(collection).CountDocuments(ctx, bson.D{}); err != nil || count != 0 {
			t.Fatalf("failed issue retained staged documents in %s: count=%d error=%v", collection, count, err)
		}
	}
	configure(bson.D{})
	if err := store.CreateIssueWithImages(issue, images); err != nil {
		t.Fatal(err)
	}
	retry, found := store.Issue(issue.ID)
	if !found || retry.Number != 1 {
		t.Fatal("retry could not reuse the rolled-back project issue number")
	}
	mustMongoProjectError(t, store.CreateIssueWithImages(issue, images), apperr.Conflict)
	if _, err := store.IssueImage(issue.ID, images[1].ID); err != nil {
		t.Fatalf("duplicate issue creation disturbed existing attachments: %v", err)
	}
}

func fixtureIssuePNG(size int) []byte {
	data := bytes.Repeat([]byte{0x42}, size)
	copy(data, []byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a})
	return data
}

func newMongoIssueContent(t *testing.T) (context.Context, *IssuesRepo) {
	t.Helper()
	ctx, db := testDatabase(t, nil)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	store, err := OpenIssuesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, store
}
