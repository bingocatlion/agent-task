// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
)

func TestRunnerControlCLI_RecoversKeyedReceipts(t *testing.T) {
	t.Setenv("MANTIS_OWNER_TOKEN", "synthetic-owner-token-for-runner-controls")
	for _, tc := range []struct {
		name, action, id, firstReply string
		status                       int
		wantCalls                    int
		wantError                    bool
	}{
		{name: "wrong dispatch identity", action: "cancel", id: "cancel-key", firstReply: "other", wantCalls: 2},
		{name: "wrong release state", action: "release", id: "release-key", firstReply: "still-occupied", wantCalls: 2},
		{name: "missing retry fields", action: "retry", id: "retry-key", firstReply: "{}", wantCalls: 2},
		{name: "gateway error", action: "retry", id: "retry-key", status: http.StatusBadGateway, wantCalls: 2},
		{name: "definitive conflict", action: "release", id: "release-key", status: http.StatusConflict,
			firstReply: `{"code":"CONFLICT","message":"original control no longer applies"}`, wantCalls: 1, wantError: true},
		{name: "legacy cancel is not repeated", action: "cancel", status: http.StatusBadGateway, wantCalls: 1, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ref := storage.RunnerDispatchRef{ProjectKey: storage.ProjectKey{Project: "demo"}, RequestID: "original-run"}
			receipt := hub.Dispatch{TaskID: "task-1", Attempt: 1, Title: "Original task", RunID: "platform-run", Status: "cancelled",
				Key: storage.NewRunnerDispatchKey(), Target: &hub.DispatchBinding{Project: ref.Project, BaseURL: "https://runner.example"}}
			if tc.action == "cancel" {
				receipt.Status, receipt.CancelRequested = "running", true
			}
			receipt.Input = storage.RunnerDispatchInput(ref, receipt.TaskID, receipt.Attempt, "Original input title")
			receipt.InputDigest = fmt.Sprintf("%x", sha256.Sum256([]byte(receipt.Input)))
			var mu sync.Mutex
			var requests []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, err := io.ReadAll(r.Body)
				var in hub.DispatchControlInput
				if err != nil || json.Unmarshal(raw, &in) != nil || in.Project != ref.Project || in.RequestID != ref.RequestID ||
					in.Action != tc.action || in.ControlRequestID != tc.id || r.URL.Path != hub.APIPrefix+"/dispatches/reconcile" {
					t.Error("CLI sent the wrong control request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				mu.Lock()
				defer mu.Unlock()
				requests = append(requests, string(raw))
				out := receipt
				if len(requests) == 1 {
					switch tc.firstReply {
					case "other":
						other := ref
						other.RequestID = "other-run"
						out.Input = storage.RunnerDispatchInput(other, receipt.TaskID, receipt.Attempt, receipt.Title)
						out.InputDigest = fmt.Sprintf("%x", sha256.Sum256([]byte(out.Input)))
					case "still-occupied":
						out.ReleasePending = true
					default:
						if tc.status != 0 {
							w.WriteHeader(tc.status)
						}
						_, _ = io.WriteString(w, tc.firstReply)
						return
					}
				}
				if err := json.NewEncoder(w).Encode(out); err != nil {
					t.Error(err)
				}
			}))
			t.Cleanup(server.Close)
			args := []string{"dispatch-reconcile", "-url", server.URL, "-project", ref.Project, "-request-id", ref.RequestID, "-action", tc.action}
			if tc.id != "" {
				args = append(args, "-control-request-id", tc.id)
			}
			if err := run(t.Context(), args); (err != nil) != tc.wantError {
				t.Errorf("want error=%v, got %v", tc.wantError, err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(requests) != tc.wantCalls || (len(requests) == 2 && requests[0] != requests[1]) {
				t.Errorf("want %d identical requests, got %v", tc.wantCalls, requests)
			}
		})
	}
}
