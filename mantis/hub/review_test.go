package hub_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"mantis.local/mantis/hub"
)

func submitReview(t *testing.T, f *dispatchFixture, agent hub.Actor, request string) hub.Claim {
	t.Helper()
	claim, err := f.store.ClaimNext(t.Context(), agent, hub.ClaimInput{Project: "demo"})
	requireNoError(t, err)
	if claim == nil {
		t.Fatal("fixture did not provide a claim")
	}
	_, err = f.store.Handoff(t.Context(), agent, hub.HandoffInput{
		LeaseInput: hub.LeaseInput{Project: claim.Project, TaskID: claim.ID, ClaimToken: claim.Token},
		ToStatus:   "review", Note: "candidate ready", RequestID: request,
	})
	requireNoError(t, err)
	return *claim
}

func postReview(t *testing.T, f *dispatchFixture, body map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	payload, err := json.Marshal(body)
	requireNoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, hub.APIPrefix+"/tasks/review", bytes.NewReader(payload))
	req.Header.Set("Authorization", "Bearer "+dispatchOwner)
	out := httptest.NewRecorder()
	f.server.ServeHTTP(out, req)
	return out
}

func TestReview_RejectsStaleSubmission_WhenTaskWasResubmitted(t *testing.T) {
	f := newDispatchFixture(t)
	owner, err := f.store.Authenticate(t.Context(), dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	agent, err := f.store.Authenticate(t.Context(), f.token, dispatchOwner)
	requireNoError(t, err)
	original := submitReview(t, f, agent, "original")
	_, err = f.store.Review(t.Context(), owner, hub.ReviewInput{
		Project: "demo", TaskID: original.ID, Verdict: "reject", Note: "revise",
	})
	requireNoError(t, err)
	revised := submitReview(t, f, agent, "revision")

	out := postReview(t, f, map[string]any{
		"project": "demo", "task_id": original.ID, "verdict": "approve",
		"expected_submission_revision": original.Attempt, "review_request_id": "old-approval",
	})

	if out.Code != http.StatusConflict {
		t.Fatalf("stale approval HTTP status = %d, want 409: %s", out.Code, out.Body)
	}
	legacy := postReview(t, f, map[string]any{
		"project": "demo", "task_id": original.ID, "verdict": "approve",
	})
	if legacy.Code != http.StatusConflict {
		t.Fatalf("unversioned approval of a resubmission returned HTTP %d, want 409", legacy.Code)
	}
	task, err := f.store.GetTask(t.Context(), owner, "demo", revised.ID)
	requireNoError(t, err)
	if task.Status != "review" || task.Attempt != revised.Attempt {
		t.Fatalf("stale approval changed current submission: %+v", task.Task)
	}
}

func TestReview_ReturnsOriginalReceipt_WhenRequestIsReplayed(t *testing.T) {
	f := newDispatchFixture(t)
	agent, err := f.store.Authenticate(t.Context(), f.token, dispatchOwner)
	requireNoError(t, err)
	submission := submitReview(t, f, agent, "submit")
	body := map[string]any{
		"project": "demo", "task_id": submission.ID, "verdict": "approve",
		"expected_submission_revision": submission.Attempt, "review_request_id": "approval",
	}
	first := postReview(t, f, body)
	if first.Code != http.StatusOK {
		t.Fatalf("initial approval HTTP status = %d, want 200: %s", first.Code, first.Body)
	}

	replay := postReview(t, f, body)

	if replay.Code != http.StatusOK || replay.Body.String() != first.Body.String() {
		t.Fatalf("replayed approval did not return the original receipt: HTTP %d: %s", replay.Code, replay.Body)
	}
	body["note"] = "different request"
	if conflict := postReview(t, f, body); conflict.Code != http.StatusConflict {
		t.Fatalf("same key with different content returned HTTP %d, want 409", conflict.Code)
	}
}
