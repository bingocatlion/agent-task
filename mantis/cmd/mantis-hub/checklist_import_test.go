// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"mantis.local/mantis/hub"
)

func TestImportChecklist_RetriesExactKeyedRequestWhenResponseIsLost(t *testing.T) {
	// given
	file := filepath.Join(t.TempDir(), "tasks.md")
	if err := os.WriteFile(file, []byte("- [ ] 1.1 Check the original request\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	var initial atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != hub.APIPrefix+"/openspec/import" {
			t.Errorf("unexpected CLI request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		data, err := io.ReadAll(r.Body)
		var in hub.ImportInput
		if err != nil || json.Unmarshal(data, &in) != nil || in.RequestID != "original-checklist" || len(in.Entries) != 1 {
			t.Error("CLI did not send the original keyed checklist")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if attempts.Add(1) == 1 {
			initial.Store(string(data))
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Errorf("could not disconnect the first reply: %v", err)
				return
			}
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
			return
		}
		if initial.Load() != string(data) {
			t.Error("CLI changed the payload while retrying")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := json.NewEncoder(w).Encode([]hub.Task{{ID: "original-task", SpecKey: "1.1"}}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("MANTIS_TOKEN", "synthetic-cli-owner-credential")
	args := []string{"-url", server.URL, "-project", "demo", "-change", "checklist",
		"-file", file, "-import-request-id", "original-checklist"}

	// when
	err := command(t.Context(), "import", args)

	// then
	if err != nil || attempts.Load() != 2 {
		t.Fatalf("expected an identical retry after response loss: %d attempts (%v)", attempts.Load(), err)
	}
}
