package hub_test

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"mantis.local/mantis/hub"
)

// TestIndependentReviewer_BatchesDecisionsWithinProject uses a dedicated
// identity to approve one inspected submission and reject a stale revision.
func TestIndependentReviewer_BatchesDecisionsWithinProject(t *testing.T) {
	f := newDispatchFixture(t)
	var reviewer hub.IssuedAgent
	f.request(t, http.MethodPost, "/reviewers", dispatchOwner, map[string]string{"project": "demo", "name": "Human reviewer"}, http.StatusOK, &reviewer)
	if !reviewer.Reviewer || reviewer.Scope != "read" {
		t.Fatal("credential did not carry the independent Reviewer role")
	}
	var capabilities hub.Capabilities
	f.request(t, http.MethodGet, "/capabilities", reviewer.Token, nil, http.StatusOK, &capabilities)
	if !slices.Contains(capabilities.MCPTools, "review_tasks") || slices.Contains(capabilities.MCPTools, "claim_task") {
		t.Fatalf("unexpected Reviewer tools: %v", capabilities.MCPTools)
	}
	f.request(t, http.MethodPost, "/tasks/next", reviewer.Token, hub.ClaimInput{Project: "demo"}, http.StatusForbidden, nil)
	f.request(t, http.MethodPost, "/reviewers", f.token, map[string]string{"project": "demo", "name": "Unauthorized"}, http.StatusForbidden, nil)

	var extra hub.Task
	f.request(t, http.MethodPost, "/tasks/create", dispatchOwner, hub.CreateTaskInput{Project: "demo", RequestID: "another",
		TaskDraft: hub.TaskDraft{Title: "Second submission"}}, http.StatusOK, &extra)
	var first, second hub.Claim
	f.request(t, http.MethodPost, "/tasks/claim", f.token, hub.ClaimTaskInput{Project: "demo", TaskID: extra.ID}, http.StatusOK, &second)
	f.request(t, http.MethodPost, "/tasks/next", f.token, hub.ClaimInput{Project: "demo"}, http.StatusOK, &first)
	for _, claim := range []hub.Claim{first, second} {
		f.request(t, http.MethodPost, "/tasks/handoff", f.token, hub.HandoffInput{
			LeaseInput: hub.LeaseInput{Project: "demo", TaskID: claim.ID, ClaimToken: claim.Token},
			ToStatus:   "review", Note: "Ready", RequestID: "review-" + claim.ID,
		}, http.StatusOK, nil)
	}

	body := map[string]any{"project": "demo", "items": []map[string]any{
		{"task_id": first.ID, "verdict": "approve", "expected_submission_revision": first.Attempt, "review_request_id": "decision-first"},
		{"task_id": second.ID, "verdict": "approve", "expected_submission_revision": second.Attempt + 1, "review_request_id": "decision-second"},
	}}
	var batch struct {
		Results []struct {
			TaskID string          `json:"task_id"`
			Task   *hub.TaskDetail `json:"task"`
			Error  *hub.Fault      `json:"error"`
		} `json:"results"`
	}
	for range 2 {
		f.request(t, http.MethodPost, "/tasks/review-batch", reviewer.Token, body, http.StatusOK, &batch)
		if len(batch.Results) != 2 || batch.Results[0].TaskID != first.ID || batch.Results[0].Task == nil ||
			batch.Results[0].Task.Status != "done" || batch.Results[1].Error == nil || batch.Results[1].Error.Code != "CONFLICT" {
			t.Fatalf("unexpected per-item decision results: %+v", batch.Results)
		}
	}
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	replayed := exercise[hub.BatchReviewReport](t, connect(t, server.URL, reviewer.Token), "review_tasks", body)
	if len(replayed.Results) != 2 || replayed.Results[0].Task == nil || replayed.Results[0].Task.Status != "done" ||
		replayed.Results[1].Error == nil || replayed.Results[1].Error.Code != "CONFLICT" {
		t.Fatalf("MCP did not preserve independent review receipts: %+v", replayed.Results)
	}
	f.request(t, http.MethodPost, "/tasks/review", reviewer.Token, hub.ReviewInput{
		Project: "another", TaskID: second.ID, Verdict: "approve", ExpectedRevision: &second.Attempt, RequestID: "cross-project",
	}, http.StatusForbidden, nil)
	f.request(t, http.MethodDelete, "/agents/"+reviewer.ID, dispatchOwner, nil, http.StatusOK, nil)
	f.request(t, http.MethodPost, "/tasks/review-batch", reviewer.Token, body, http.StatusUnauthorized, nil)
}
