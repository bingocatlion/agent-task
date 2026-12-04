package hub_test

import (
	"net/http"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

// TestWritebackReceipt_BindsFingerprint verifies acknowledgement replay
// and rejects reuse of its identity for another on-disk image.
func TestWritebackReceipt_BindsFingerprint(t *testing.T) {
	f := newDispatchFixture(t)
	var claimed hub.Claim
	f.request(t, http.MethodPost, "/tasks/next", f.token, hub.ClaimInput{Project: "demo"}, http.StatusOK, &claimed)
	f.request(t, http.MethodPost, "/tasks/handoff", f.token, hub.HandoffInput{
		LeaseInput: hub.LeaseInput{Project: "demo", TaskID: claimed.ID, ClaimToken: claimed.Token},
		ToStatus:   "review", Note: "Ready", RequestID: "ready",
	}, http.StatusOK, nil)
	f.request(t, http.MethodPost, "/tasks/review", dispatchOwner, hub.ReviewInput{
		Project: "demo", TaskID: claimed.ID, Verdict: "approve", ExpectedRevision: &claimed.Attempt, RequestID: "review",
	}, http.StatusOK, nil)
	var pending []hub.PendingTask
	f.request(t, http.MethodGet, "/projects/demo/changes/runner/pending", dispatchOwner, nil, http.StatusOK, &pending)
	if len(pending) != 1 {
		t.Fatalf("expected one approved item, got %d", len(pending))
	}
	mismatch := hub.WritebackMismatch{TaskID: claimed.ID, Reason: "edited", Line: 3, ObservedFingerprint: strings.Repeat("3", 64)}
	f.request(t, http.MethodPost, "/openspec/conflict", dispatchOwner, hub.SyncInput{
		Project: "demo", Change: "runner", ConfirmationID: "conflict-1", FileSHA256: strings.Repeat("4", 64),
		Tasks: pending, Mismatches: []hub.WritebackMismatch{mismatch},
	}, http.StatusOK, nil)
	const record = "/projects/demo/changes/runner/writeback-receipts/"
	var conflict hub.WritebackRecord
	f.request(t, http.MethodGet, record+"conflict-1", dispatchOwner, nil, http.StatusOK, &conflict)
	if conflict.Outcome != "conflict" || len(conflict.Mismatches) != 1 || conflict.Mismatches[0] != mismatch {
		t.Fatal("conflict receipt lost the observed line or fingerprint")
	}
	f.request(t, http.MethodGet, record+"conflict-1", f.token, nil, http.StatusForbidden, nil)
	fingerprint := strings.Repeat("1", 64)
	report := map[string]any{"project": "demo", "change": "runner", "tasks": pending,
		"confirmation_id": "confirmed-1", "file_sha256": fingerprint}
	var receipt struct {
		Acknowledged   int    `json:"acknowledged"`
		ConfirmationID string `json:"confirmation_id"`
		FileSHA256     string `json:"file_sha256"`
	}
	for range 2 {
		f.request(t, http.MethodPost, "/openspec/ack", dispatchOwner, report, http.StatusOK, &receipt)
		if receipt.Acknowledged != 1 || receipt.ConfirmationID != "confirmed-1" || receipt.FileSHA256 != fingerprint {
			t.Fatalf("wrong receipt: %+v", receipt)
		}
	}
	report["file_sha256"] = strings.Repeat("2", 64)
	f.request(t, http.MethodPost, "/openspec/ack", dispatchOwner, report, http.StatusConflict, nil)
	var saved hub.WritebackRecord
	f.request(t, http.MethodGet, record+"confirmed-1", dispatchOwner, nil, http.StatusOK, &saved)
	if saved.FileSHA256 != fingerprint || saved.Outcome != "confirmed" ||
		len(saved.Tasks) != 1 || saved.Tasks[0].SubmissionRevision != claimed.Attempt {
		t.Fatal("confirmation receipt did not retain the originally inspected revision and file")
	}
}
