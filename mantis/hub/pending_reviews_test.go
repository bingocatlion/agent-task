// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"net/http"
	"net/url"
	"testing"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
)

type reviewQueuePage struct {
	Items  []storage.PendingTaskReview `json:"items"`
	Cursor string                      `json:"next_cursor"`
}

func TestPendingReviewsReturnsOnlyCurrentSubmissionAndKeepsCursorAfterDecision(t *testing.T) {
	f := newDispatchFixture(t)
	agent, err := f.store.Authenticate(t.Context(), f.token, dispatchOwner)
	requireNoError(t, err)
	original := submitReview(t, f, agent, "original")
	var extra hub.Task
	f.request(t, "POST", "/tasks/create", dispatchOwner, hub.CreateTaskInput{
		Project: "demo", RequestID: "create-submission", TaskDraft: hub.TaskDraft{Title: "Other submission"},
	}, http.StatusOK, &extra)
	other := submitReview(t, f, agent, "other")
	if other.ID != extra.ID {
		t.Fatalf("unexpected submission: %+v", other.Task)
	}
	var unsubmitted hub.Task
	f.request(t, "POST", "/tasks/create", dispatchOwner, hub.CreateTaskInput{
		Project: "demo", RequestID: "create-draft", TaskDraft: hub.TaskDraft{Title: "Still a draft"},
	}, http.StatusOK, &unsubmitted)

	const path = "/projects/demo/pending-reviews"
	var first reviewQueuePage
	f.request(t, "GET", path+"?limit=1", dispatchOwner, nil, http.StatusOK, &first)
	if len(first.Items) != 1 || first.Cursor == "" || first.Items[0].Revision != 1 {
		t.Fatalf("unexpected first page: %+v", first)
	}
	item := first.Items[0]
	if item.Project != "demo" || (item.TaskID != original.ID && item.TaskID != other.ID) || item.Title == "" {
		t.Fatalf("pending review has the wrong source: %+v", item)
	}
	approval := map[string]any{"project": "demo", "task_id": item.TaskID, "verdict": "approve",
		"expected_submission_revision": item.Revision, "review_request_id": "remove-anchor"}
	if out := postReview(t, f, approval); out.Code != http.StatusOK {
		t.Fatalf("approve HTTP %d: %s", out.Code, out.Body)
	}
	var next reviewQueuePage
	f.request(t, "GET", path+"?limit=1&cursor="+url.QueryEscape(first.Cursor), dispatchOwner, nil, http.StatusOK, &next)
	if len(next.Items) != 1 || next.Items[0].TaskID == item.TaskID || next.Items[0].TaskID == unsubmitted.ID || next.Cursor != "" {
		t.Fatalf("unexpected page after removing anchor: %+v", next)
	}
	revisedID := next.Items[0].TaskID
	f.request(t, "POST", "/tasks/review", dispatchOwner, map[string]any{
		"project": "demo", "task_id": revisedID, "verdict": "reject", "note": "Revise",
		"expected_submission_revision": next.Items[0].Revision, "review_request_id": "reject-original",
	}, http.StatusOK, nil)

	var afterReject reviewQueuePage
	f.request(t, "GET", path, dispatchOwner, nil, http.StatusOK, &afterReject)
	if afterReject.Items == nil || len(afterReject.Items) != 0 || afterReject.Cursor != "" {
		t.Fatalf("decided submissions are still visible: %+v", afterReject)
	}
	var claim hub.Claim
	f.request(t, "POST", "/tasks/claim", f.token, hub.ClaimTaskInput{Project: "demo", TaskID: revisedID, RequestID: "claim-revision"}, http.StatusOK, &claim)
	f.request(t, "POST", "/tasks/handoff", f.token, hub.HandoffInput{
		LeaseInput: hub.LeaseInput{Project: claim.Project, TaskID: claim.ID, ClaimToken: claim.Token, LeaseGeneration: claim.LeaseGeneration},
		ToStatus:   "review", Note: "Revised submission", RequestID: "submit-revision",
	}, http.StatusOK, nil)
	var current reviewQueuePage
	f.request(t, "GET", path, dispatchOwner, nil, http.StatusOK, &current)
	if len(current.Items) != 1 || current.Items[0].TaskID != revisedID || current.Items[0].Revision != next.Items[0].Revision+1 {
		t.Fatalf("resubmission did not replace the old revision: %+v", current)
	}
	approval["task_id"], approval["expected_submission_revision"], approval["review_request_id"] = revisedID, next.Items[0].Revision, "stale-review"
	if out := postReview(t, f, approval); out.Code != http.StatusConflict {
		t.Fatalf("stale review HTTP %d: %s", out.Code, out.Body)
	}
}

func TestPendingReviewsScopesCursorAndHidesItemsFromOrdinaryAndRevokedCollaborators(t *testing.T) {
	f := newDispatchFixture(t)
	const path = "/projects/demo/pending-reviews"
	const other = "/projects/other/pending-reviews"
	agent, err := f.store.Authenticate(t.Context(), f.token, dispatchOwner)
	requireNoError(t, err)
	submitReview(t, f, agent, "original")
	f.request(t, "POST", "/tasks/create", dispatchOwner, hub.CreateTaskInput{
		Project: "demo", RequestID: "create-second", TaskDraft: hub.TaskDraft{Title: "Second submission"},
	}, http.StatusOK, nil)
	submitReview(t, f, agent, "second")

	f.request(t, "POST", "/projects", dispatchOwner, hub.Project{ID: "other"}, http.StatusOK, nil)
	for _, scope := range []string{"read", "write", "admin"} {
		var member hub.IssuedAgent
		f.request(t, "POST", "/agents", dispatchOwner, hub.AgentInput{Project: "demo", Name: scope, Scope: scope}, http.StatusOK, &member)
		var hidden reviewQueuePage
		f.request(t, "GET", path+"?limit=1", member.Token, nil, http.StatusOK, &hidden)
		if hidden.Items == nil || len(hidden.Items) != 0 || hidden.Cursor != "" {
			t.Fatalf("scope %s can infer pending reviews: %+v", scope, hidden)
		}
		f.request(t, "GET", other, member.Token, nil, http.StatusForbidden, nil)
	}
	var reviewer hub.IssuedAgent
	f.request(t, "POST", "/reviewers", dispatchOwner, hub.ReviewerInput{Project: "demo", Name: "Reviewer"}, http.StatusOK, &reviewer)
	var page reviewQueuePage
	f.request(t, "GET", path+"?limit=1", reviewer.Token, nil, http.StatusOK, &page)
	if len(page.Items) != 1 || page.Cursor == "" {
		t.Fatalf("the Reviewer cannot view their queue: %+v", page)
	}
	cursor := "?cursor=" + url.QueryEscape(page.Cursor)
	f.request(t, "GET", path+cursor, dispatchOwner, nil, http.StatusBadRequest, nil)
	f.request(t, "GET", other+cursor, reviewer.Token, nil, http.StatusForbidden, nil)
	var ownerPage reviewQueuePage
	f.request(t, "GET", path+"?limit=1", dispatchOwner, nil, http.StatusOK, &ownerPage)
	f.request(t, "GET", other+"?cursor="+url.QueryEscape(ownerPage.Cursor), dispatchOwner, nil, http.StatusBadRequest, nil)
	f.request(t, "GET", path+"?limit=101", reviewer.Token, nil, http.StatusBadRequest, nil)
	f.request(t, "GET", path+"?cursor=malformed", reviewer.Token, nil, http.StatusBadRequest, nil)
	f.request(t, "DELETE", "/agents/"+reviewer.ID, dispatchOwner, nil, http.StatusOK, nil)
	f.request(t, "GET", path+cursor, reviewer.Token, nil, http.StatusUnauthorized, nil)
}
