// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

func TestRuleSync_PreservesUserBytesAndRejectsEditedManagedRules(t *testing.T) {
	// Given real Hub rules and workspaces with hand-written content.
	ctx := t.Context()
	dir := t.TempDir()
	store, err := hub.Open(filepath.Join(dir, "hub.sqlite"), hub.Options{})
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
	const token = "test-rule-sync-owner-token-for-sqlite"
	owner, err := store.Authenticate(ctx, token, token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	publish := func(body string) {
		t.Helper()
		if _, err := store.PublishRule(ctx, owner, hub.RuleInput{Slug: "review", Body: body}); err != nil {
			t.Fatal(err)
		}
	}
	publish("Original review procedure")
	if _, err := store.BindRule(ctx, owner, hub.RuleBinding{Project: "demo", Slug: "review"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateRuleSet(ctx, owner, hub.RuleSetInput{Slug: "runtime-only", Name: "Runtime only", Global: true}); err != nil {
		t.Fatal(err)
	}
	zero := 0
	const taskOnly = "Instructions visible only for a database migration task"
	if _, err := store.PutRuleFile(ctx, owner, hub.RuleFileInput{RuleSet: "runtime-only", LogicalPath: "migration.md",
		Body: taskOnly, AppliesToLabels: []string{"db-migration"}, ExpectedVersion: &zero}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReleaseRuleSet(ctx, owner, hub.RuleSetReleaseInput{RuleSet: "runtime-only", ExpectedRelease: &zero,
		RequestID: "workspace-fixture-task-rule"}); err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewHandler(store, token)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	t.Setenv("MANTIS_TOKEN", token)
	run := func(op, target string, flags ...string) error {
		return command(ctx, op, append([]string{"-url", server.URL, "-project", "demo", "-dir", dir, "-target", target}, flags...))
	}
	files := []struct{ target, path, prelude string }{
		{"codex", "AGENTS.md", ""},
		{"claude", "CLAUDE.md", ""},
		{"cursor", ".cursor/rules/mantis.mdc", "---\r\ndescription: Workspace notes\r\nalwaysApply: true\r\n---\r\n"},
	}
	read := func(path string) string {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	const custom = "# Owner notes\r\n\r\nKeep this wording.\r\n"
	const footer = "\r\nPostscript with user instructions.\r\n"
	for _, file := range files {
		path := filepath.Join(dir, filepath.FromSlash(file.path))
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(file.prelude+custom), 0640); err != nil {
			t.Fatal(err)
		}
		if err := run("rules-diff", file.target); err != nil {
			t.Fatal(err)
		}
		if got := read(path); got != file.prelude+custom {
			t.Fatalf("diff changed user content for %s", file.target)
		}
		if err := run("rules-sync", file.target, "-dry-run"); err != nil {
			t.Fatal(err)
		}
		if got := read(path); got != file.prelude+custom {
			t.Fatalf("dry-run changed user content for %s", file.target)
		}
		if err := run("rules-sync", file.target); err != nil {
			t.Fatal(err)
		}
		got := read(path)
		if !strings.HasPrefix(got, file.prelude+custom) || !strings.Contains(got, "Original review procedure\r\n") ||
			!strings.Contains(got, "<!-- hub:begin ") || !strings.Contains(got, "<!-- hub:end -->\r\n") {
			t.Fatalf("initial sync did not preserve CRLF and write a managed block for %s: %q", file.target, got)
		}
		if strings.Contains(got, taskOnly) {
			t.Fatalf("workspace sync wrote a task-only rule into %s", file.path)
		}
		if err := os.WriteFile(path, []byte(got+footer), 0640); err != nil {
			t.Fatal(err)
		}
	}

	// When the release changes and the workspace syncs, a local managed edit requires explicit resolution.
	publish("Updated review procedure")
	for _, file := range files {
		t.Run(file.target, func(t *testing.T) {
			path := filepath.Join(dir, filepath.FromSlash(file.path))
			before := read(path)
			if err := run("rules-status", file.target); err != nil {
				t.Fatal(err)
			}
			if err := run("rules-sync", file.target); err != nil {
				t.Fatal(err)
			}
			got := read(path)
			if got == before || !strings.HasPrefix(got, file.prelude+custom) || !strings.HasSuffix(got, footer) ||
				!strings.Contains(got, "Updated review procedure\r\n") {
				t.Fatalf("sync overwrote bytes outside the managed block or missed the new version: %q", got)
			}
			tampered := strings.ReplaceAll(got, "Updated review procedure", "Local edits inside managed rules")
			if err := os.WriteFile(path, []byte(tampered), 0640); err != nil {
				t.Fatal(err)
			}

			// Then ordinary sync preserves the conflict, and a deliberate replacement restores the exact approved block.
			err := run("rules-sync", file.target)
			if err == nil || !strings.Contains(err.Error(), "managed rule block was edited") || read(path) != tampered {
				t.Fatalf("expected a non-destructive managed block conflict, got %v", err)
			}
			if err := run("rules-sync", file.target, "-force"); err != nil {
				t.Fatal(err)
			}
			if restored := read(path); restored != got {
				t.Fatal("forced sync did not reproduce the approved rules and preserve surrounding bytes")
			}
			if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0640 {
				t.Fatalf("sync changed file mode: %v %v", info, err)
			}
		})
	}
	// The initial project binding is retained across file sync.
	if got, err := store.Rules(ctx, owner, hub.RuleQuery{Project: "demo"}); err != nil || got.Digest == "" {
		t.Fatal(errors.Join(err, errors.New("sync lost the published project binding or digest")))
	}
	if _, err := store.CreateRuleSet(ctx, owner, hub.RuleSetInput{Slug: "requires-variable", Name: "Strict", Global: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutRuleFile(ctx, owner, hub.RuleFileInput{RuleSet: "requires-variable", LogicalPath: "strict.md",
		Body: "Use {{ required_setting }}.", ExpectedVersion: &zero}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReleaseRuleSet(ctx, owner, hub.RuleSetReleaseInput{RuleSet: "requires-variable", ExpectedRelease: &zero,
		RequestID: "workspace-invalid-template-fixture"}); err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		path := filepath.Join(dir, filepath.FromSlash(file.path))
		original := read(path)
		if err := run("rules-sync", file.target); hub.PublicFault(err).Code != "RULE_TEMPLATE" {
			t.Fatalf("strict template did not fail before sync for %s: %v", file.target, err)
		}
		if read(path) != original {
			t.Fatalf("template failure changed the existing rule file for %s", file.target)
		}
	}
}
