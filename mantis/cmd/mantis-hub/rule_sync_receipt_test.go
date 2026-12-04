// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"mantis.local/mantis/hub"
)

func TestRuleSync_RecoversACommittedReceiptAfterTheResponseIsLost(t *testing.T) {
	ctx := t.Context()
	worktree := t.TempDir()
	store, err := hub.Open(filepath.Join(t.TempDir(), "hub.sqlite"), hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const token = "receipt-test-owner-token-with-test-scope"
	owner, err := store.Authenticate(ctx, token, token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PublishRule(ctx, owner, hub.RuleInput{Slug: "review", Body: "Verified workspace rules"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.BindRule(ctx, owner, hub.RuleBinding{Project: "demo", Slug: "review"}); err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewHandler(store, token)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(worktree, "AGENTS.md")
	var reports atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == hub.APIPrefix+"/rules/workspaces/sync" && reports.Add(1) == 1 {
			data, err := os.ReadFile(file)
			if err != nil || !strings.Contains(string(data), "Verified workspace rules") {
				t.Errorf("CLI submitted the receipt before installing the rules: %v", err)
			}
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, r)
			if recorder.Code != http.StatusOK {
				t.Errorf("could not confirm the receipt before severing the connection: %d %s", recorder.Code, recorder.Body.String())
			}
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
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	t.Setenv("MANTIS_TOKEN", token)
	args := []string{"-url", server.URL, "-project", "demo", "-target", "codex", "-dir", worktree, "-machine", "workspace-test"}
	for _, operation := range []string{"rules-diff", "rules-status"} {
		if err := command(ctx, operation, args); err != nil {
			t.Fatal(err)
		}
	}
	if reports.Load() != 0 {
		t.Fatal("preview commands reported a synchronization")
	}
	if err := command(ctx, "rules-sync", args); err != nil {
		t.Fatal(err)
	}
	if reports.Load() != 2 {
		t.Fatalf("expected a bounded retry with the original request, saw %d submissions", reports.Load())
	}
	info, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := command(ctx, "rules-sync", args); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(file)
	if err != nil || !os.SameFile(info, after) || reports.Load() != 2 {
		t.Fatalf("unchanged sync rewrote a file or created another confirmation: %v, submissions %d", err, reports.Load())
	}
	client, err := newClient(server.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	var seen []map[string]any
	if err := client.call(ctx, http.MethodGet, "/projects/demo/rule-sync-receipts", nil, &seen); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 1 || seen[0]["revision"] != float64(1) || seen[0]["machine"] != "workspace-test" {
		t.Fatalf("lost response created more than one durable revision: %+v", seen)
	}
	var events hub.EventPage
	if err := client.call(ctx, http.MethodGet, "/projects/demo/events", nil, &events); err != nil {
		t.Fatal(err)
	}
	var audits int
	for _, event := range events.Items {
		if event.Kind == "rule.synced" {
			audits++
		}
	}
	if audits != 1 {
		t.Fatalf("expected one audit event for replayed receipt, got %d", audits)
	}
	reader, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "Local reader", Scope: "read"})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("MANTIS_TOKEN", reader.Token)
	other := t.TempDir()
	readerArgs := []string{"-url", server.URL, "-project", "demo", "-target", "codex", "-dir", other, "-machine", "workspace-test"}
	if err := command(ctx, "rules-sync", readerArgs); err != nil {
		t.Fatalf("read-only credential can still synchronize rules locally: %v", err)
	}
	body, err := os.ReadFile(filepath.Join(other, "AGENTS.md"))
	if err != nil || !strings.Contains(string(body), "Verified workspace rules") || reports.Load() != 2 {
		t.Fatalf("reader's local sync did not preserve its access boundary: %v", err)
	}
}
