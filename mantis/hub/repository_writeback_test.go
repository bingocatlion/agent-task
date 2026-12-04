package hub_test

import (
	"net/http"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

// TestBoundWriteback_RejectsAnUnboundOrDifferentSource exercises a plan linked
// to a real repository identity on the public import and acknowledgement routes.
func TestBoundWriteback_RejectsAnUnboundOrDifferentSource(t *testing.T) {
	f := newDispatchFixture(t)
	var repo struct {
		ID     string `json:"id"`
		Remote string `json:"remote"`
	}
	f.request(t, http.MethodPost, "/repositories", dispatchOwner, map[string]string{
		"project": "demo", "remote": "git@github.com:example/workspace.git", "openspec_root": "openspec",
	}, http.StatusOK, &repo)
	if repo.ID == "" || repo.Remote != "github.com/example/workspace" {
		t.Fatalf("repository identity did not normalize as expected: %+v", repo)
	}
	var tasks []hub.Task
	input := map[string]any{"project": "demo", "change": "bound", "repository_id": repo.ID,
		"source_sha256": strings.Repeat("a", 64), "entries": []hub.ImportEntry{
			{Key: "1.1", Title: "Bound task", Fingerprint: strings.Repeat("b", 64)},
		}}
	f.request(t, http.MethodPost, "/openspec/import", dispatchOwner, input, http.StatusOK, &tasks)
	var lease hub.Claim
	f.request(t, http.MethodPost, "/tasks/claim", f.token, hub.ClaimTaskInput{Project: "demo", TaskID: tasks[0].ID}, http.StatusOK, &lease)
	f.request(t, http.MethodPost, "/tasks/handoff", f.token, hub.HandoffInput{
		LeaseInput: hub.LeaseInput{Project: "demo", TaskID: lease.ID, ClaimToken: lease.Token},
		ToStatus:   "review", Note: "Ready", RequestID: "bound-handoff",
	}, http.StatusOK, nil)
	f.request(t, http.MethodPost, "/tasks/review", dispatchOwner, hub.ReviewInput{
		Project: "demo", TaskID: lease.ID, Verdict: "approve", ExpectedRevision: &lease.Attempt, RequestID: "bound-review",
	}, http.StatusOK, nil)
	var pending []map[string]any
	f.request(t, http.MethodGet, "/projects/demo/changes/bound/pending", dispatchOwner, nil, http.StatusOK, &pending)
	if len(pending) != 1 {
		t.Fatal("expected one pending task")
	}
	source, ok := pending[0]["source"].(map[string]any)
	if !ok || source["repository_id"] != repo.ID || source["path"] != "openspec/changes/bound/tasks.md" {
		t.Fatalf("pending checkout source mismatch: %+v", source)
	}
	ack := map[string]any{"project": "demo", "change": "bound", "tasks": pending,
		"confirmation_id": "bound-confirm", "file_sha256": strings.Repeat("c", 64)}
	f.request(t, http.MethodPost, "/openspec/ack", dispatchOwner, ack, http.StatusConflict, nil)
	ack["repository_id"], ack["source_path"] = repo.ID, "tasks.md"
	f.request(t, http.MethodPost, "/openspec/ack", dispatchOwner, ack, http.StatusConflict, nil)
	ack["source_path"] = "openspec/changes/bound/tasks.md"
	input["source_sha256"] = strings.Repeat("d", 64)
	f.request(t, http.MethodPost, "/openspec/import", dispatchOwner, input, http.StatusOK, nil)
	f.request(t, http.MethodPost, "/openspec/ack", dispatchOwner, ack, http.StatusConflict, nil)
	f.request(t, http.MethodGet, "/projects/demo/changes/bound/pending", dispatchOwner, nil, http.StatusOK, &pending)
	ack["tasks"] = pending
	f.request(t, http.MethodPost, "/openspec/ack", dispatchOwner, ack, http.StatusOK, nil)
	input["source_sha256"] = strings.Repeat("e", 64)
	f.request(t, http.MethodPost, "/openspec/import", dispatchOwner, input, http.StatusOK, nil)
	f.request(t, http.MethodPost, "/openspec/ack", dispatchOwner, ack, http.StatusOK, nil)
}
