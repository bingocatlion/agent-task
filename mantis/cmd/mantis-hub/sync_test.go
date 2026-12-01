package main

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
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
