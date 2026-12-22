// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaPendingReviewsUsesCurrentSubmissionAndReviewerGrant(t *testing.T) {
	_, store, project, otherProject := runtimeFixture(t)
	ctx := t.Context()
	task := createLeaseTask(t, store, project)
	submission := submitForReview(t, store, project, task.ID, "queue-submission")
	read := func(id, bearer string, key storage.ProjectKey) ([]storage.PendingTaskReview, error) {
		t.Helper()
		return store.PendingReviews(ctx, storage.PendingTaskReviewQuery{
			ProjectKey: key, Credential: bearer, Principal: id, PageSize: 1,
		})
	}
	worker, err := read("agent", testAgentBearer, project)
	if err != nil || len(worker) != 0 {
		t.Fatalf("ordinary Agent received pending reviews: %+v %v", worker, err)
	}
	grantInput := storage.RuntimeCredentialChange{
		Tenant: project.Tenant, Project: project.Project, AgentID: "agent", OwnerCredential: testOwnerBearer,
	}
	if _, err := store.PutRuntimeProjectGrant(ctx, grantInput,
		storage.AgentProjectGrant{Scope: "read", Reviewer: true, Enabled: true}, 1); err != nil {
		t.Fatal(err)
	}
	self, err := read("agent", testAgentBearer, project)
	if err != nil || len(self) != 0 {
		t.Fatalf("Reviewer received their own submission: %+v %v", self, err)
	}
	if _, _, err := store.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{
		ProjectKey: project, OwnerCredential: testOwnerBearer, ID: "reviewer", Name: "Reviewer",
		Scope: "read", Reviewer: true, Credential: testReviewerBearer,
	}); err != nil {
		t.Fatal(err)
	}
	items, err := read("reviewer", testReviewerBearer, project)
	if err != nil || len(items) != 1 || items[0].TaskID != task.ID || items[0].Revision != submission.SubmissionRevision {
		t.Fatalf("authorized Reviewer cannot see current submission: %+v %v", items, err)
	}
	_, err = read("reviewer", testReviewerBearer, otherProject)
	assertRuntimeFault(t, err, "FORBIDDEN")
	_, err = store.Review(ctx, storage.TaskReview{
		TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: task.ID, Credential: testReviewerBearer},
		Verdict:    "approve", Revision: items[0].Revision, RequestID: "approve-pending",
	})
	if err != nil {
		t.Fatal(err)
	}
	settled, err := read("reviewer", testReviewerBearer, project)
	if err != nil || len(settled) != 0 {
		t.Fatalf("approved submission remains in the queue: %+v %v", settled, err)
	}
}
