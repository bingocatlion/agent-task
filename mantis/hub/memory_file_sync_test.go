// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

func TestMemoryFileSync_ThreeWayConflictRequiresReviewedResolution(t *testing.T) {
	f := newDispatchFixture(t)
	const path = "/memory/files/sync"
	var first, advanced, diverged, replay, resolved struct {
		State      string `json:"state"`
		ConflictID string `json:"conflict_id"`
		Head       struct {
			Version int    `json:"version"`
			Digest  string `json:"digest"`
		} `json:"head"`
	}
	sync := func(expect int, request, body string, out any) {
		t.Helper()
		f.request(t, "POST", path, dispatchOwner, map[string]any{"project": "demo", "machine": "shared",
			"logical_path": "memory/notes.md", "expected_version": expect, "request_id": request, "content": body}, http.StatusOK, out)
	}
	sync(0, "save-original", "Original notes", &first)
	sync(first.Head.Version, "save-published", "Committed on computer A", &advanced)
	sync(first.Head.Version, "save-diverged", "Other changes password=fixture1234", &diverged)
	sync(first.Head.Version, "save-diverged", "Other changes password=fixture1234", &replay)
	if first.State != "applied" || first.Head.Version != 1 || advanced.Head.Version != 2 ||
		diverged.State != "conflict" || diverged.ConflictID == "" || diverged.Head != advanced.Head || diverged != replay {
		t.Fatal("sync did not preserve the published head or replay its durable receipt")
	}
	ref := map[string]string{"project": "demo", "conflict_id": diverged.ConflictID}
	var conflict struct {
		Base     *hub.Memory `json:"base"`
		Current  *hub.Memory `json:"current"`
		Incoming string      `json:"incoming"`
	}
	f.request(t, "POST", "/memory/files/conflicts/get", f.token, ref, http.StatusForbidden, nil)
	f.request(t, "POST", "/memory/files/conflicts/get", dispatchOwner, ref, http.StatusOK, &conflict)
	if conflict.Base == nil || conflict.Base.Body != "Original notes" || conflict.Current == nil ||
		conflict.Current.Body != "Committed on computer A" || conflict.Incoming != "Other changes [REDACTED]" {
		t.Fatal("reviewers did not receive the base, current and redacted incoming copies")
	}
	decide := map[string]any{"project": "demo", "conflict_id": diverged.ConflictID, "expected_version": 1,
		"request_id": "approve-notes", "resolution": "incoming"}
	f.request(t, "POST", "/memory/files/conflicts/resolve", dispatchOwner, decide, http.StatusConflict, nil)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	owner := connect(t, server.URL, dispatchOwner)
	worker := connect(t, server.URL, f.token)
	list := hub.MemoryFileConflictsQuery{Project: "demo", Machine: "shared"}
	if _, err := call[hub.MemoryFileConflictPage](t.Context(), worker, "memory_file_conflicts", list); hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("a Worker could see the conflict list: %v", err)
	}
	page, err := call[hub.MemoryFileConflictPage](t.Context(), owner, "memory_file_conflicts", list)
	requireNoError(t, err)
	if len(page.Items) != 1 || page.Items[0].ConflictID != diverged.ConflictID {
		t.Fatal("Owner could not find the staged conflict through MCP")
	}
	decide["expected_version"] = 2
	mcpResult, err := call[hub.MemoryFileSyncResult](t.Context(), owner, "memory_file_conflict_resolve", decide)
	requireNoError(t, err)
	f.request(t, "POST", "/memory/files/conflicts/resolve", dispatchOwner, decide, http.StatusOK, &resolved)
	if mcpResult.State != "resolved" || mcpResult.Head.Version != 3 || mcpResult.Head.Digest != resolved.Head.Digest ||
		resolved.State != "resolved" || resolved.Head.Version != 3 || len(resolved.Head.Digest) != 64 {
		t.Fatal("approving a candidate did not publish a new version")
	}
	var visible hub.Memory
	f.request(t, "POST", "/memory/files/get", dispatchOwner, hub.MemoryFileRef{Project: "demo", Machine: "shared",
		LogicalPath: "memory/notes.md"}, http.StatusOK, &visible)
	if visible.Version != 3 || !strings.HasSuffix(visible.Body, "[REDACTED]") {
		t.Fatal("publishing the reviewed incoming copy did not preserve redaction")
	}
	sync(3, "after-approval", "Later workspace revision", &advanced)
	draft := hub.MemoryFileResolutionInput{
		MemoryFileConflictRef: hub.MemoryFileConflictRef{Project: "demo", ConflictID: diverged.ConflictID},
		ExpectedVersion:       2, RequestID: "approve-notes", Resolution: "incoming",
	}
	payload, err := json.Marshal(draft)
	requireNoError(t, err)
	digest := sha256.Sum256(payload)
	query := hub.MemoryFileReceiptQuery{Project: draft.Project, RequestID: draft.RequestID, InputSHA256: hex.EncodeToString(digest[:])}
	if _, err := call[hub.MemoryFileReceipt](t.Context(), worker, "memory_file_resolution_receipt", query); hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("a Worker could look up the decision: %v", err)
	}
	receipt, err := call[hub.MemoryFileReceipt](t.Context(), owner, "memory_file_resolution_receipt", query)
	requireNoError(t, err)
	if receipt.Result == nil || *receipt.Result != mcpResult || advanced.Head.Version != 4 {
		t.Fatalf("MCP returned a different decision after a later edit: %+v", receipt.Result)
	}
}
