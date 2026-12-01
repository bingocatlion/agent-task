// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"net/http"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

func TestTaskDependencyView_ReportsSameGateInBoardAndDetail(t *testing.T) {
	// given
	f := newDispatchFixture(t)
	const change = "view-plan"
	var items []hub.Task
	f.request(t, "POST", "/openspec/import", dispatchOwner, hub.ImportInput{Project: "demo", Change: change, Goal: "Project plan evidence", Entries: []hub.ImportEntry{
		{Key: "first", Title: "Prepare release", Fingerprint: strings.Repeat("a", 64)},
		{Key: "second", Title: "Verify release", Fingerprint: strings.Repeat("b", 64), Dependencies: []string{"first"}},
	}}, http.StatusOK, &items)
	type item struct {
		ID           string `json:"id"`
		Dependencies []struct {
			ID        string `json:"id"`
			Status    string `json:"status"`
			Satisfied bool   `json:"satisfied"`
		} `json:"dependencies"`
	}
	assertGate := func(status string, ready bool) {
		t.Helper()
		var detail item
		var board []item
		f.request(t, "GET", "/projects/demo/tasks/"+items[1].ID, dispatchOwner, nil, http.StatusOK, &detail)
		f.request(t, "GET", "/projects/demo/tasks", dispatchOwner, nil, http.StatusOK, &board)
		for _, response := range append(board, detail) {
			if response.ID == detail.ID && (len(response.Dependencies) != 1 || response.Dependencies[0].ID != items[0].ID ||
				response.Dependencies[0].Status != status || response.Dependencies[0].Satisfied != ready) {
				t.Fatalf("expected prerequisite %s in %s, satisfied=%t, got %+v", items[0].ID, status, ready, response)
			}
		}
	}
	// when
	assertGate("todo", false)
	var claim hub.Claim
	f.request(t, "POST", "/tasks/next", f.token, hub.ClaimInput{Project: "demo", Change: change}, http.StatusOK, &claim)
	f.request(t, "POST", "/tasks/handoff", f.token, map[string]string{"project": "demo", "task_id": claim.ID,
		"claim_token": claim.Token, "request_id": "dep-review", "to_status": "review", "note": "ready for review"}, http.StatusOK, nil)
	// then
	assertGate("review", true)
}
