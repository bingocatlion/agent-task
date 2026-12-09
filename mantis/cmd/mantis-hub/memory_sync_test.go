// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"mantis.local/mantis/hub"
)

func TestMemorySync_ReplaysLostUploadAndReviewsDivergedWorkspaces(t *testing.T) {
	ctx := t.Context()
	store, err := hub.Open(filepath.Join(t.TempDir(), "hub.db"), hub.Options{})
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
	const key = "memory-sync-fixture-owner-token-not-for-production"
	owner, err := store.Authenticate(ctx, key, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewHandler(store, key)
	if err != nil {
		t.Fatal(err)
	}
	var lost atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == hub.APIPrefix+"/memory/files/sync" && lost.CompareAndSwap(false, true) {
			finished := httptest.NewRecorder()
			handler.ServeHTTP(finished, r)
			if finished.Code != http.StatusOK {
				t.Errorf("interrupted upload did not commit: %d", finished.Code)
			}
			http.Error(w, "simulated response loss", http.StatusBadGateway)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	t.Setenv("MANTIS_TOKEN", key)
	a, b, stateDir := t.TempDir(), t.TempDir(), t.TempDir()
	write := func(root, name, content string) {
		t.Helper()
		filename := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(filename), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filename, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	check := func(root, name, want string) {
		t.Helper()
		body, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(name)))
		if err != nil || string(body) != want {
			t.Fatalf("%s: got %q, want %q, err %v", name, body, want, err)
		}
	}
	run := func(root string) error {
		return command(ctx, "memory-sync", []string{"-url", server.URL, "-project", "demo", "-machine", "shared",
			"-dir", root, "-state-dir", stateDir})
	}
	managed := fmt.Sprintf("<!-- hub:begin project=demo rules_digest=%s content_sha256=%s -->\nCentrally managed.\n<!-- hub:end -->\n",
		strings.Repeat("a", 64), strings.Repeat("b", 64))
	files := map[string]string{"AGENTS.md": "Start here.\n", "CLAUDE.md": "Build instructions.\n",
		"CLAUDE.local.md": "Local conventions.\n", "memory/guide.md": "User preferences.\n", ".cursor/rules/local.mdc": "Cursor notes.\n"}
	for name, content := range files {
		write(a, name, content)
	}
	write(a, "AGENTS.md", files["AGENTS.md"]+managed)
	write(a, ".cursor/rules/managed.mdc", "<!-- hub:managed project=demo -->\nGenerated rules.\n")
	if err := run(a); err != nil || !lost.Load() {
		t.Fatalf("expected the same invocation to recover its lost acknowledgement: %v", err)
	}
	if err := run(a); err != nil {
		t.Fatal(err)
	}
	if err := run(b); err != nil {
		t.Fatal(err)
	}
	for name, content := range files {
		check(b, name, content)
	}
	ref := hub.MemoryFileRef{Project: "demo", Machine: "shared", LogicalPath: "AGENTS.md"}
	remote, err := store.GetMemoryFile(ctx, owner, ref)
	if err != nil || remote.Version != 1 || remote.Body != files["AGENTS.md"] {
		t.Fatalf("replaying the upload duplicated a version or uploaded the managed block: %+v, %v", remote, err)
	}
	if _, err := os.Stat(filepath.Join(b, ".cursor/rules/managed.mdc")); !os.IsNotExist(err) {
		t.Fatal("a generated rule was copied as memory")
	}
	write(a, "AGENTS.md", "Workstation A.\n"+managed)
	write(b, "AGENTS.md", "Workstation B.\n")
	if err := run(a); err != nil {
		t.Fatal(err)
	}
	if err := run(b); err != nil {
		t.Fatal(err)
	}
	check(b, "AGENTS.md", "Workstation B.\n")
	client, err := newClient(server.URL, key)
	if err != nil {
		t.Fatal(err)
	}
	var pending struct {
		Items []hub.MemoryFileConflictRef `json:"items"`
	}
	if err := client.call(ctx, http.MethodPost, "/memory/files/conflicts/list", map[string]string{"project": "demo", "machine": "shared"}, &pending); err != nil {
		t.Fatal(err)
	}
	if len(pending.Items) != 1 {
		t.Fatalf("expected one pending conflict, got %d", len(pending.Items))
	}
	var review hub.MemoryFileSyncResult
	const merged = "Workstations A and B.\n"
	resolution := map[string]any{"project": "demo", "conflict_id": pending.Items[0].ConflictID,
		"expected_version": 2, "resolution": "merged", "content": merged, "request_id": "approve-reviewed-merge"}
	if err := client.call(ctx, http.MethodPost, "/memory/files/conflicts/resolve", resolution, &review); err != nil {
		t.Fatal(err)
	}
	if review.Head.Version != 3 || review.State != "resolved" {
		t.Fatalf("unexpected resolution result: %+v", review)
	}
	if err := run(b); err != nil {
		t.Fatal(err)
	}
	if err := run(a); err != nil {
		t.Fatal(err)
	}
	check(a, "AGENTS.md", merged+managed)
	check(b, "AGENTS.md", merged)
}

func TestMemorySync_RecoversDurableUploadAfterLocalDeletion(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	open := func() *hub.Store {
		t.Helper()
		s, err := hub.Open(path, hub.Options{})
		check(err)
		t.Cleanup(func() { check(s.Close()) })
		return s
	}
	writer := open()
	check(writer.Init(ctx))
	peer := open()
	const token = "synthetic-owner-token-memory-sync-restart"
	t.Setenv("MANTIS_TOKEN", token)
	owner, err := writer.Authenticate(ctx, token, token)
	check(err)
	const project, machine, filename = "demo", "shared", "AGENTS.md"
	_, err = writer.CreateProject(ctx, owner, hub.Project{ID: project})
	check(err)
	firstHandler, err := hub.NewHandler(writer, token)
	check(err)
	peerHandler, err := hub.NewHandler(peer, token)
	check(err)
	var sends, lookups atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case hub.APIPrefix + "/memory/files/sync":
			if sends.Add(1) == 1 {
				committed := httptest.NewRecorder()
				firstHandler.ServeHTTP(committed, r)
				if committed.Code != http.StatusOK {
					t.Errorf("first upload did not commit: %d", committed.Code)
				}
			}
			http.Error(w, "drop upload response", http.StatusBadGateway)
		case hub.APIPrefix + "/memory/files/sync/receipt":
			lookups.Add(1)
			peerHandler.ServeHTTP(w, r)
		default:
			peerHandler.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(server.Close)

	root, stateDir := t.TempDir(), t.TempDir()
	file := filepath.Join(root, filename)
	const original, replacement = "Original workspace memory before loss\n", "Peer published a later memory\n"
	check(os.WriteFile(file, []byte(original), 0600))
	args := []string{"-url", server.URL, "-project", project, "-machine", machine, "-dir", root, "-state-dir", stateDir}
	if err := command(ctx, "memory-sync", args); err == nil || sends.Load() != 2 {
		t.Fatalf("two lost upload replies did not leave an unresolved attempt: %d sends, %v", sends.Load(), err)
	}
	files, err := os.ReadDir(stateDir)
	check(err)
	if len(files) != 1 {
		t.Fatalf("expected the existing SQLite state file, got %d files", len(files))
	}
	raw, err := os.ReadFile(filepath.Join(stateDir, files[0].Name()))
	check(err)
	if strings.Contains(string(raw), original) {
		t.Fatal("the sync journal stored the original workspace contents")
	}
	ref := hub.MemoryFileRef{Project: project, Machine: machine, LogicalPath: filename}
	later, err := peer.PutMemoryFile(ctx, owner, hub.MemoryFileInput{MemoryFileRef: ref, Content: replacement})
	check(err)
	if later.Version != 2 {
		t.Fatalf("expected a peer revision after the lost upload, got %d", later.Version)
	}
	check(os.Remove(file))
	check(command(ctx, "memory-sync", args))
	check(command(ctx, "memory-sync", args))
	if sends.Load() != 2 || lookups.Load() != 1 {
		t.Fatalf("restarted sync resent the upload or rechecked a settled receipt: %d sends, %d lookups", sends.Load(), lookups.Load())
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatalf("receipt recovery restored a deliberately deleted local file: %v", err)
	}
	current, err := peer.GetMemoryFile(ctx, owner, ref)
	check(err)
	if current.Version != later.Version || current.Body != later.Body {
		t.Fatal("receipt recovery changed the peer's later workspace revision")
	}
	canonical, err := filepath.EvalSymlinks(root)
	check(err)
	state, err := openMemorySyncState(ctx, stateDir, strings.Join([]string{server.URL, project, machine, canonical}, "\x00"))
	check(err)
	t.Cleanup(func() { check(state.Close()) })
	tx, err := state.BeginTx(ctx, nil)
	check(err)
	defer tx.Rollback()
	base, err := memoryBaseline(ctx, tx, filename)
	check(err)
	if base.Version != 1 || base.LocalDigest != ruleChecksum(original) || base.RemoteDigest != ruleChecksum(original) || base.Pending != nil {
		t.Fatalf("recovery did not record the exact first commit as its baseline: %+v", base)
	}
}
