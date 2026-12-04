package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/openspecfile"
)

// TestSyncBoundSource_RequiresMatchingGitCheckoutAndPath uses two local Git
// repositories with identical task bytes to detect wrong workspace writes.
func TestSyncBoundSource_RequiresMatchingGitCheckoutAndPath(t *testing.T) {
	const original = "- [ ] 1.1 Verified\r\n- [ ] 1.2 Unrelated\r\n"
	const expectedPath = "openspec/changes/test/tasks.md"
	setup := func(remote string) string {
		t.Helper()
		root := t.TempDir()
		for _, args := range [][]string{{"init", "-q"}, {"config", "--local", "remote.origin.url", remote}} {
			cmd := exec.CommandContext(t.Context(), "git", append([]string{"-C", root}, args...)...)
			if output, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("set up fixture checkout: %v %s", err, output)
			}
		}
		target := filepath.Join(root, filepath.FromSlash(expectedPath))
		if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, []byte(original), 0600); err != nil {
			t.Fatal(err)
		}
		return root
	}
	right := setup("https://github.com/example/workspace.git")
	wrong := setup("https://github.com/example/unrelated.git")
	alternate := filepath.Join(right, "tasks.md")
	if err := os.WriteFile(alternate, []byte(original), 0600); err != nil {
		t.Fatal(err)
	}
	items, err := openspecfile.Parse([]byte(original), false)
	if err != nil {
		t.Fatal(err)
	}
	var acknowledgements atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			if err := json.NewEncoder(w).Encode([]hub.PendingTask{{
				TaskID: "approved", Key: items[0].Entry.Key, Fingerprint: items[0].Entry.Fingerprint, SubmissionRevision: 1,
				Source: &hub.PlanSource{RepositoryID: "source-one", Remote: "github.com/example/workspace", Path: expectedPath},
			}}); err != nil {
				t.Error(err)
			}
			return
		}
		acknowledgements.Add(1)
		var report hub.SyncInput
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if report.RepositoryID != "source-one" || report.SourcePath != expectedPath {
			t.Error("confirmation omitted the checked repository and path")
		}
		if err := json.NewEncoder(w).Encode(hub.SyncReceipt{
			Acknowledged: len(report.Tasks), ConfirmationID: report.ConfirmationID, FileSHA256: report.FileSHA256,
		}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	client, err := newClient(server.URL, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{filepath.Join(wrong, filepath.FromSlash(expectedPath)), alternate} {
		if err := synchronize(t.Context(), client, "demo", "test", file, 0); err == nil {
			t.Fatal("wrong checkout or path was accepted")
		}
		got, err := os.ReadFile(file)
		if err != nil || string(got) != original {
			t.Fatal("rejected file was modified", err)
		}
	}
	if acknowledgements.Load() != 0 {
		t.Fatal("rejected sources unexpectedly sent a confirmation")
	}
	file := filepath.Join(right, filepath.FromSlash(expectedPath))
	if err := synchronize(t.Context(), client, "demo", "test", file, 0); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(file)
	if err != nil || string(got) != "- [x] 1.1 Verified\r\n- [ ] 1.2 Unrelated\r\n" || acknowledgements.Load() != 1 {
		t.Fatal("bound source did not write exactly the expected bytes", err)
	}
}
