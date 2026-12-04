// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

func TestScopedRules_InstallsNativeFilesAndSafelyRetiresObsoleteRules(t *testing.T) {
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
	const token = "owner-key-for-rule-delivery-fixture-1"
	handler, err := hub.NewHandler(store, token)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	c, err := newClient(server.URL, token)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("MANTIS_TOKEN", token)
	write := func(method, route string, payload any) {
		t.Helper()
		var receipt map[string]any
		if err := c.call(ctx, method, route, payload, &receipt); err != nil {
			t.Fatalf("%s: %v", route, err)
		}
	}
	write(http.MethodPost, "/projects", hub.Project{ID: "demo"})
	write(http.MethodPost, "/rule-sets", map[string]any{"slug": "engineering", "name": "Engineering", "global": true})
	const scopedBody = "Require integration coverage for migration changes."
	write(http.MethodPut, "/rule-sets/files", map[string]any{"rule_set": "engineering", "logical_path": "db/migrations.md",
		"expected_version": 0, "apply_mode": "globs", "globs": []string{"db/**/*.sql", "schema/*.sql"}, "body": scopedBody})
	write(http.MethodPut, "/rule-sets/files", map[string]any{"rule_set": "engineering", "logical_path": "follow-up.md",
		"expected_version": 0, "target": "cursor", "apply_mode": "intelligent", "description": "Use when documenting API changes",
		"body": "Record the API compatibility evidence."})
	write(http.MethodPut, "/rule-sets/files", map[string]any{"rule_set": "engineering", "logical_path": "manual.md",
		"expected_version": 0, "target": "cursor", "apply_mode": "manual", "body": "Review a release by request."})
	write(http.MethodPut, "/rule-sets/files", map[string]any{"rule_set": "engineering", "logical_path": "always.md",
		"expected_version": 0, "target": "cursor", "apply_mode": "always", "body": "Always preserve cursor context."})
	write(http.MethodPut, "/rule-sets/files", map[string]any{"rule_set": "engineering", "logical_path": "shared.md",
		"expected_version": 0, "body": "Use the review checklist."})
	var rejected map[string]any
	err = c.call(ctx, http.MethodPut, "/rule-sets/files", map[string]any{"rule_set": "engineering", "logical_path": "bad.md",
		"expected_version": 0, "apply_mode": "globs", "globs": []string{"../data/*.sql"}, "body": "Invalid delivery."}, &rejected)
	if hub.PublicFault(err).Code != "VALIDATION" {
		t.Fatalf("expected invalid traversal pattern to be rejected: %v", err)
	}
	write(http.MethodPost, "/rule-sets/releases", map[string]any{"rule_set": "engineering", "expected_release": 0, "request_id": "publish-native-rules"})
	sync := func(commandName, target string, flags ...string) error {
		return command(ctx, commandName, append([]string{"-url", server.URL, "-project", "demo", "-dir", worktree, "-target", target}, flags...))
	}
	read := func(name string) string {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(worktree, filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	writeLocal := func(name, body string) {
		t.Helper()
		path := filepath.Join(worktree, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0640); err != nil {
			t.Fatal(err)
		}
	}
	const manualPath = ".claude/rules/team.md"
	const manualBody = "# Owner's local rules\r\n"
	writeLocal(manualPath, manualBody)
	for _, target := range []string{"codex", "claude", "cursor"} {
		if err := sync("rules-sync", target); err != nil {
			t.Fatalf("%s sync: %v", target, err)
		}
	}
	if got := read("AGENTS.md"); !strings.Contains(got, "db/**/*.sql") || !strings.Contains(got, scopedBody) {
		t.Fatalf("Codex missing scoped instruction: %q", got)
	}
	if strings.Contains(read("CLAUDE.md"), scopedBody) || strings.Contains(read(".cursor/rules/mantis.mdc"), scopedBody) {
		t.Fatal("a path-scoped rule was copied into an always-loaded file")
	}
	findRule := func(dir, needle string) string {
		t.Helper()
		entries, err := os.ReadDir(filepath.Join(worktree, dir))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			path := dir + "/" + entry.Name()
			if !entry.IsDir() && strings.Contains(read(path), needle) {
				return path
			}
		}
		t.Fatalf("missing %q inside %s", needle, dir)
		return ""
	}
	claudePath := findRule(".claude/rules", scopedBody)
	cursorPath := findRule(".cursor/rules", scopedBody)
	intelligentPath := findRule(".cursor/rules", "Record the API compatibility evidence.")
	claude := read(claudePath)
	if !strings.HasPrefix(claude, "---\npaths:\n") || !strings.Contains(claude, `"db/**/*.sql"`) {
		t.Fatalf("Claude paths front matter invalid: %q", claude)
	}
	cursor := read(cursorPath)
	if !strings.HasPrefix(cursor, "---\n") || !strings.Contains(cursor, "globs:") || !strings.Contains(cursor, "alwaysApply: false") {
		t.Fatalf("Cursor glob front matter invalid: %q", cursor)
	}
	if got := read(intelligentPath); !strings.Contains(got, `description: "Use when documenting API changes"`) ||
		!strings.Contains(got, "alwaysApply: false") || strings.Contains(got, "globs:") {
		t.Fatalf("Cursor intelligent rule invalid: %q", got)
	}
	if got := read(findRule(".cursor/rules", "Review a release by request.")); !strings.HasPrefix(got, "---\nalwaysApply: false\n---") {
		t.Fatalf("Cursor manual rule invalid: %q", got)
	}
	if got := read(findRule(".cursor/rules", "Always preserve cursor context.")); !strings.HasPrefix(got, "---\nalwaysApply: true\n---") {
		t.Fatalf("Cursor always rule invalid: %q", got)
	}
	// A Git checkout may convert an unchanged generated file to CRLF.
	claude = strings.ReplaceAll(claude, "\n", "\r\n")
	writeLocal(claudePath, claude)
	if err := sync("rules-sync", "claude", "-claude-mode", "import"); err != nil {
		t.Fatal(err)
	}
	imported := read(".hub/rules/claude.md")
	if !strings.Contains(read("CLAUDE.md"), "@.hub/rules/claude.md") || !strings.Contains(imported, "Use the review checklist.") ||
		strings.Contains(imported, scopedBody) || read(claudePath) != claude {
		t.Fatal("Claude import did not keep path-based rules separate")
	}

	// An obsolete generated rule is still protected if locally edited.
	writeLocal(claudePath, strings.Replace(claude, scopedBody, "Local edit", 1))
	write(http.MethodPut, "/rule-overrides", map[string]any{"project": "demo", "logical_path": "db/migrations.md", "merge_mode": "remove", "expected_version": 0})
	rootBefore := read("CLAUDE.md")
	if err := sync("rules-diff", "claude"); err != nil {
		t.Fatal(err)
	}
	if err := sync("rules-sync", "claude"); err == nil || !strings.Contains(err.Error(), "managed rule") {
		t.Fatalf("obsolete edited file was not treated as a conflict: %v", err)
	}
	if got := read(claudePath); !strings.Contains(got, "Local edit") || read("CLAUDE.md") != rootBefore {
		t.Fatal("conflicted rule was changed or sync did not preflight all files")
	}
	writeLocal(claudePath, claude)
	for _, target := range []string{"claude", "cursor"} {
		if err := sync("rules-sync", target); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{claudePath, cursorPath, ".hub/rules/claude.md"} {
		if _, err := os.Stat(filepath.Join(worktree, path)); !os.IsNotExist(err) {
			t.Fatalf("obsolete generated file still exists: %s, %v", path, err)
		}
	}
	if read(manualPath) != manualBody || !strings.Contains(read(intelligentPath), "API compatibility") {
		t.Fatal("cleanup changed an unrelated rule file")
	}
}
