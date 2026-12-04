package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/openspecfile"
)

func TestSynchronize_RecordsSourceConflict_WhenApprovedChecklistWasEdited(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := hub.Open(filepath.Join(dir, "hub.db"), hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const key = "owner-token-for-sync-conflict-test"
	owner, err := store.Authenticate(ctx, key, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	items, err := openspecfile.Parse([]byte("- [ ] 1.1 Original requirement\r\n"), false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Import(ctx, owner, hub.ImportInput{Project: "demo", Change: "change",
		Entries: []hub.ImportEntry{items[0].Entry}}); err != nil {
		t.Fatal(err)
	}
	issued, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "Test worker"})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := store.Authenticate(ctx, issued.Token, key)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := store.ClaimNext(ctx, agent, hub.ClaimInput{Project: "demo"})
	if err != nil || claim == nil {
		t.Fatalf("claim = %+v, err = %v", claim, err)
	}
	if _, err = store.Handoff(ctx, agent, hub.HandoffInput{
		LeaseInput: hub.LeaseInput{Project: "demo", TaskID: claim.ID, ClaimToken: claim.Token},
		ToStatus:   "review", Note: "ready", RequestID: "submit",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Review(ctx, owner, hub.ReviewInput{Project: "demo", TaskID: claim.ID, Verdict: "approve"}); err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewHandler(store, key)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := newClient(server.URL, key)
	if err != nil {
		t.Fatal(err)
	}
	const edited = "- [ ] 1.1 Edited requirement\r\n"
	checklist := filepath.Join(dir, "tasks.md")
	if err = os.WriteFile(checklist, []byte(edited), 0600); err != nil {
		t.Fatal(err)
	}

	if err := synchronize(ctx, client, "demo", "change", checklist, 0); err == nil {
		t.Fatal("expected a writeback conflict")
	}
	var detail struct {
		Status     string `json:"status"`
		SyncStatus string `json:"spec_sync_status"`
	}
	if err := client.call(ctx, "GET", "/projects/demo/tasks/"+claim.ID, nil, &detail); err != nil {
		t.Fatal(err)
	}
	if detail.Status != "done" || detail.SyncStatus != "conflict" {
		t.Fatalf("approved task status after failed synchronization = %+v, want done with conflict", detail)
	}
	if data, err := os.ReadFile(checklist); err != nil || string(data) != edited {
		t.Fatalf("source changed despite conflict: %q, %v", data, err)
	}

	// Restore the original working copy, then simulate writing the file without
	// delivering the acknowledgement. Only an Owner may resume the sync.
	const original = "- [ ] 1.1 Original requirement\r\n"
	if err := os.WriteFile(checklist, []byte(original), 0600); err != nil {
		t.Fatal(err)
	}
	untrusted, err := newClient(server.URL, issued.Token)
	if err != nil {
		t.Fatal(err)
	}
	var fault *hub.Fault
	if err := synchronize(ctx, untrusted, "demo", "change", checklist, 0); !errors.As(err, &fault) || fault.Code != "FORBIDDEN" {
		t.Fatalf("unauthorized workspace synchronization returned %v", err)
	}
	if data, err := os.ReadFile(checklist); err != nil || string(data) != original {
		t.Fatalf("unauthorized synchronization changed the working copy: %q, %v", data, err)
	}
	pending, err := store.Pending(ctx, owner, "demo", "change")
	if err != nil || len(pending) != 1 || pending[0].SubmissionRevision != claim.Attempt {
		t.Fatalf("conflict did not retain a versioned pending entry: %+v, %v", pending, err)
	}
	if n, err := openspecfile.Writeback(checklist, pending); err != nil || n != 1 {
		t.Fatalf("pre-acknowledgement writeback changed %d entries: %v", n, err)
	}
	for range 2 {
		if err := synchronize(ctx, client, "demo", "change", checklist, 0); err != nil {
			t.Fatal(err)
		}
	}
	var receipt map[string]int
	if err := client.call(ctx, "POST", "/openspec/ack", hub.SyncInput{
		Project: "demo", Change: "change", Tasks: pending,
	}, &receipt); err != nil {
		t.Fatalf("same acknowledgement could not be replayed: %v", err)
	}
	if data, err := os.ReadFile(checklist); err != nil || string(data) != "- [x] 1.1 Original requirement\r\n" {
		t.Fatalf("recovered synchronization did not preserve CRLF: %q, %v", data, err)
	}
	if err := client.call(ctx, "GET", "/projects/demo/tasks/"+claim.ID, nil, &detail); err != nil {
		t.Fatal(err)
	}
	if detail.Status != "done" || detail.SyncStatus != "synced" {
		t.Fatalf("task did not recover to done with synced state: %+v", detail)
	}
	events, err := store.Events(ctx, owner, "demo", 0)
	if err != nil {
		t.Fatal(err)
	}
	counts := make(map[string]int)
	for _, event := range events.Items {
		counts[event.Kind]++
	}
	if counts["spec_sync_conflict"] != 1 || counts["spec_synced"] != 1 {
		t.Fatalf("unexpected writeback transition counts: %+v", counts)
	}
}

// TestSyncPreview_reportsExactChangesWithoutWriting inspects the normal CLI
// entry point and rejects an acknowledgement during preview.
func TestSyncPreview_reportsExactChangesWithoutWriting(t *testing.T) {
	const before = "# Checklist\r\n\r\n- [ ] 1.1 Ready\r\n- [ ] 1.2 Unrelated\r\n"
	file := filepath.Join(t.TempDir(), "tasks.md")
	if err := os.WriteFile(file, []byte(before), 0600); err != nil {
		t.Fatal(err)
	}
	items, err := openspecfile.Parse([]byte(before), false)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || !strings.HasSuffix(r.URL.Path, "/pending") {
			t.Errorf("preview made an unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode([]hub.PendingTask{{
			TaskID: "approved", Key: items[0].Entry.Key, Fingerprint: items[0].Entry.Fingerprint, SubmissionRevision: 1,
		}}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("MANTIS_TOKEN", "synthetic-preview-owner-token")
	stdout, err := os.CreateTemp(t.TempDir(), "preview-")
	if err != nil {
		t.Fatal(err)
	}
	oldOut := os.Stdout
	os.Stdout = stdout
	defer func() { os.Stdout = oldOut }()
	err = command(t.Context(), "sync", []string{"-url", server.URL, "-project", "demo", "-change", "test", "-file", file, "-dry-run"})
	if closeErr := stdout.Close(); err != nil || closeErr != nil {
		t.Fatal(errors.Join(err, closeErr))
	}
	data, err := os.ReadFile(stdout.Name())
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Before  string `json:"before_sha256"`
		After   string `json:"after_sha256"`
		Changes []struct {
			Line   int    `json:"line"`
			Before string `json:"before"`
			After  string `json:"after"`
		} `json:"changes"`
	}
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	if result.Before == "" || result.Before == result.After || len(result.Changes) != 1 ||
		result.Changes[0].Line != 3 || result.Changes[0].Before != "- [ ] 1.1 Ready" || result.Changes[0].After != "- [x] 1.1 Ready" {
		t.Fatalf("unexpected preview: %s", data)
	}
	read, err := os.ReadFile(file)
	if err != nil || string(read) != before {
		t.Fatal("preview changed the checklist", err)
	}
}

// TestSynchronize_ReusesReceiptAfterResponseLoss verifies a real socket abort
// after the server receives the successful write confirmation.
func TestSynchronize_ReusesReceiptAfterResponseLoss(t *testing.T) {
	const original = "- [ ] 1.1 Verified\r\n- [ ] 1.2 Unchanged\r\n"
	file := filepath.Join(t.TempDir(), "tasks.md")
	if err := os.WriteFile(file, []byte(original), 0600); err != nil {
		t.Fatal(err)
	}
	items, err := openspecfile.Parse([]byte(original), false)
	if err != nil {
		t.Fatal(err)
	}
	reports := make(chan hub.SyncInput, 2)
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			if err := json.NewEncoder(w).Encode([]hub.PendingTask{{
				TaskID: "approved", Key: items[0].Entry.Key, Fingerprint: items[0].Entry.Fingerprint, SubmissionRevision: 1,
			}}); err != nil {
				t.Error(err)
			}
			return
		}
		if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/openspec/ack") {
			t.Errorf("unexpected confirmation request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var input hub.SyncInput
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		reports <- input
		if attempts.Add(1) == 1 {
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
			return
		}
		if err := json.NewEncoder(w).Encode(hub.SyncReceipt{
			Acknowledged: len(input.Tasks), ConfirmationID: input.ConfirmationID, FileSHA256: input.FileSHA256,
		}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	client, err := newClient(server.URL, "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := synchronize(t.Context(), client, "demo", "change", file, 0); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("wanted one bounded retry, got %d reports", attempts.Load())
	}
	first, second := <-reports, <-reports
	const expected = "- [x] 1.1 Verified\r\n- [ ] 1.2 Unchanged\r\n"
	data, err := os.ReadFile(file)
	if err != nil || string(data) != expected {
		t.Fatal("retry altered the expected source image", err)
	}
	if first.ConfirmationID == "" || first.ConfirmationID != second.ConfirmationID ||
		first.FileSHA256 != second.FileSHA256 || first.FileSHA256 != fmt.Sprintf("%x", sha256.Sum256(data)) {
		t.Fatal("confirmation did not replay the verified image and request identity")
	}
}

func TestReportWriteback_ReplaysOriginalReportWhenCommitOutcomeIsUnknown(t *testing.T) {
	var first atomic.Pointer[json.RawMessage]
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if attempts.Add(1) == 1 {
			first.Store(&body)
			w.WriteHeader(http.StatusServiceUnavailable)
			if err := json.NewEncoder(w).Encode(hub.Fault{Code: "COMMIT_UNKNOWN", Message: "Replay the confirmation."}); err != nil {
				t.Error(err)
			}
			return
		}
		if previous := first.Load(); previous == nil || string(body) != string(*previous) {
			t.Error("the retry changed the original report")
		}
		var report hub.SyncInput
		if err := json.Unmarshal(body, &report); err != nil || report.ConfirmationID == "" {
			t.Errorf("missing replayable report: %v", err)
		}
		if err := json.NewEncoder(w).Encode(hub.SyncReceipt{
			Acknowledged: len(report.Tasks), ConfirmationID: report.ConfirmationID, FileSHA256: report.FileSHA256,
		}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	client, err := newClient(server.URL, "test")
	if err != nil {
		t.Fatal(err)
	}
	err = reportWriteback(t.Context(), client, "/openspec/ack", hub.SyncInput{
		Project: "demo", Change: "change", FileSHA256: strings.Repeat("a", 64),
		Tasks: []hub.PendingTask{{TaskID: "approved", Key: "1.1", Fingerprint: strings.Repeat("b", 64), SubmissionRevision: 2}},
	})
	if err != nil || attempts.Load() != 2 {
		t.Fatalf("expected one exact retry after COMMIT_UNKNOWN, attempts=%d: %v", attempts.Load(), err)
	}
}
