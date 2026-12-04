package hub_test

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

func TestMCPMemory_VisibleVersionsExportAndTombstone(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	reader, err := f.store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "Memory reader", Scope: "read"})
	requireNoError(t, err)
	other, err := f.store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "Other writer", Scope: "write"})
	requireNoError(t, err)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	write, read, peer := connect(t, server.URL, f.token), connect(t, server.URL, reader.Token), connect(t, server.URL, other.Token)
	key := hub.MemoryQuery{Project: "demo", Scope: "project", Key: "bug/refund"}
	input := hub.MemoryInput{MemoryQuery: key, Body: "Old refund fixture. password=mock-credential-only"}
	first, err := call[hub.Memory](ctx, write, "memory_put", input)
	requireNoError(t, err)
	input.ExpectedVersion, input.Body = &first.Version, "Updated refund root cause. "+strings.Repeat("evidence ", 40)+" outside-preview"
	second, err := call[hub.Memory](ctx, write, "memory_put", input)
	requireNoError(t, err)
	_, err = call[hub.Memory](ctx, write, "memory_put", hub.MemoryInput{
		MemoryQuery: hub.MemoryQuery{Project: "demo", Scope: "agent", Key: "private/observations"}, Body: "private-evidence-should-stay-hidden", // gitleaks:allow (test Agent memory path)
	})
	requireNoError(t, err)
	_, err = call[hub.Memory](ctx, write, "memory_put", hub.MemoryInput{
		MemoryQuery: hub.MemoryQuery{Project: "demo", Scope: "project", Key: "bug/timing"}, Body: "Timing root cause.",
	})
	requireNoError(t, err)
	get := func(version int) map[string]any {
		return map[string]any{"project": "demo", "scope": "project", "key": key.Key, "version": version}
	}
	got, err := call[hub.Memory](ctx, read, "memory_get", get(1))
	requireNoError(t, err)
	if got.Version != 1 || !strings.Contains(got.Body, "[REDACTED]") || strings.Contains(got.Body, "mock-credential-only") {
		t.Fatal("explicit historical lookup did not use the stored sanitized version")
	}
	got, err = call[hub.Memory](ctx, read, "memory_get", get(0))
	requireNoError(t, err)
	if got.Version != 2 || got.Body != second.Body {
		t.Fatal("explicit latest lookup did not return the same version as the writer")
	}
	_, err = call[hub.Memory](ctx, read, "memory_get", map[string]any{
		"project": "demo", "scope": "agent", "owner": second.Author, "key": "private/observations", // gitleaks:allow (test Agent memory path)
	})
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("read credential could get another Agent's memory: %v", err)
	}
	type page struct {
		Items      []json.RawMessage `json:"items"`
		NextCursor string            `json:"next_cursor"`
	}
	query := map[string]any{"project": "demo", "limit": 1, "key_prefix": "bug/"}
	list, err := call[page](ctx, read, "memory_list", query)
	requireNoError(t, err)
	if len(list.Items) != 1 || list.NextCursor == "" || strings.Contains(string(list.Items[0]), `"body"`) {
		t.Fatal("memory list must return metadata and an opaque continuation")
	}
	query["cursor"] = list.NextCursor
	rest, err := call[page](ctx, read, "memory_list", query)
	requireNoError(t, err)
	if len(rest.Items) != 1 || rest.NextCursor != "" || string(rest.Items[0]) == string(list.Items[0]) ||
		strings.Contains(string(rest.Items[0]), "outside-preview") || strings.Contains(string(list.Items[0]), "outside-preview") {
		t.Fatal("memory list did not return a distinct and bounded second page")
	}
	_, err = call[page](ctx, peer, "memory_list", query)
	if hub.PublicFault(err).Code != "VALIDATION" {
		t.Fatalf("a different identity reused the cursor: %v", err)
	}
	type exported struct {
		Content string `json:"content"`
		Count   int    `json:"count"`
	}
	format := map[string]any{"project": "demo", "format": "jsonl"}
	lines, err := call[exported](ctx, read, "memory_export", format)
	requireNoError(t, err)
	if lines.Count != 2 || !strings.Contains(lines.Content, "outside-preview") ||
		strings.Contains(lines.Content, "Old refund fixture") || strings.Contains(lines.Content, "private-evidence-should-stay-hidden") {
		t.Fatal("export did not apply principal and latest-revision visibility")
	}
	format["format"] = "markdown"
	markdown, err := call[exported](ctx, read, "memory_export", format)
	requireNoError(t, err)
	if markdown.Count != 2 || !strings.Contains(markdown.Content, "## bug/refund") {
		t.Fatal("Markdown export did not render both entries")
	}

	type deletion struct {
		Through int `json:"deleted_through_version"`
	}
	remove := map[string]any{"project": "demo", "scope": "project", "key": key.Key, "expected_version": 2, "request_id": "delete-refund"}
	_, err = call[deletion](ctx, peer, "memory_delete", remove)
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("another author could delete shared memory: %v", err)
	}
	deleted, err := call[deletion](ctx, write, "memory_delete", remove)
	requireNoError(t, err)
	if deleted.Through != 2 {
		t.Fatal("soft delete did not fence the observed version")
	}
	_, err = call[hub.Memory](ctx, read, "memory_get", get(1))
	if hub.PublicFault(err).Code != "NOT_FOUND" {
		t.Fatalf("direct history lookup survived soft deletion: %v", err)
	}
	history, err := call[[]hub.Memory](ctx, read, "memory_history", key)
	requireNoError(t, err)
	result, err := call[[]hub.Memory](ctx, read, "memory_search", hub.MemoryQuery{Project: "demo", Text: "refund"})
	requireNoError(t, err)
	if len(history) != 0 || len(result) != 0 {
		t.Fatal("soft-deleted content remained visible in an existing API")
	}
	list, err = call[page](ctx, read, "memory_list", map[string]any{"project": "demo", "scope": "project"})
	requireNoError(t, err)
	if len(list.Items) != 1 || strings.Contains(string(list.Items[0]), "bug/refund") {
		t.Fatal("soft-deleted content persisted in the metadata catalog")
	}
	format["format"] = "jsonl"
	lines, err = call[exported](ctx, read, "memory_export", format)
	requireNoError(t, err)
	if lines.Count != 1 || strings.Contains(lines.Content, "bug/refund") {
		t.Fatal("soft-deleted content was exported")
	}
	f.request(t, "POST", "/memory/get", reader.Token, get(2), 404, nil)
	input.ExpectedVersion = nil
	_, err = call[hub.Memory](ctx, write, "memory_put", input)
	if hub.PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("an old unversioned writer resurrected deleted memory: %v", err)
	}
	input.ExpectedVersion, input.Body = &deleted.Through, "Replacement verified from new evidence."
	recreated, err := call[hub.Memory](ctx, write, "memory_put", input)
	requireNoError(t, err)
	if recreated.Version != 3 {
		t.Fatal("intentional recreation did not advance the old version")
	}
	input.ExpectedVersion, input.Body = nil, "Retried content from before deletion"
	_, err = call[hub.Memory](ctx, write, "memory_put", input)
	if hub.PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("a stale unversioned write could replace the recreated memory: %v", err)
	}
	replayed, err := call[deletion](ctx, write, "memory_delete", remove)
	requireNoError(t, err)
	if replayed != deleted {
		t.Fatal("delete replay did not return the original receipt")
	}
	got, err = call[hub.Memory](ctx, read, "memory_get", get(0))
	requireNoError(t, err)
	if got.Version != 3 {
		t.Fatal("old delete replay affected the replacement version")
	}
	history, err = call[[]hub.Memory](ctx, read, "memory_history", key)
	requireNoError(t, err)
	if len(history) != 1 || history[0].Version != 3 {
		t.Fatal("recreation resurrected retired versions")
	}
}

func TestMemoryExport_LimitsPageBytesAndResumesAtLastExportedItem(t *testing.T) {
	f := newDispatchFixture(t)
	const bytesPerItem = 240 * 1024
	for i, suffix := range []string{"A", "B", "C", "D", "E", "F", "G", "H", "I"} {
		f.request(t, "POST", "/memory", dispatchOwner, hub.MemoryInput{
			MemoryQuery: hub.MemoryQuery{Project: "demo", Key: "export/" + suffix},
			Body:        strings.Repeat(suffix, bytesPerItem+i),
		}, 200, nil)
	}
	input := hub.MemoryExportInput{MemoryCatalogQuery: hub.MemoryCatalogQuery{Project: "demo", KeyPrefix: "export/"}, Format: "jsonl"}
	var first, second hub.MemoryExport
	f.request(t, "POST", "/memory/export", dispatchOwner, input, 200, &first)
	if first.Count <= 0 || first.Count >= 9 || first.NextCursor == "" || len(first.Content) > 2<<20 {
		t.Fatal("first export page was not bounded by encoded bytes")
	}
	input.Cursor = first.NextCursor
	f.request(t, "POST", "/memory/export", dispatchOwner, input, 200, &second)
	if first.Count+second.Count != 9 || second.NextCursor != "" {
		t.Fatal("size-limited pagination lost an entry")
	}
	seen := make(map[string]bool)
	for line := range strings.SplitSeq(strings.TrimSuffix(first.Content+second.Content, "\n"), "\n") {
		var item hub.Memory
		if err := json.Unmarshal([]byte(line), &item); err != nil || seen[item.Key] || len(item.Body) < bytesPerItem {
			t.Fatal("export did not preserve full contents and unique continuation")
		}
		seen[item.Key] = true
	}
}

func TestMCPMemory_FiveFileClassesAndOwnerOnlyRestore(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	owner, worker := connect(t, server.URL, dispatchOwner), connect(t, server.URL, f.token)
	for _, path := range []string{"CLAUDE.md", "CLAUDE.local.md", "memory/patterns.md", "AGENTS.md", ".cursor/rules/team.mdc"} {
		put := map[string]any{"project": "demo", "machine": "fixture-mac", "logical_path": path, "content": "fixture " + path}
		_, err := call[hub.Memory](ctx, worker, "memory_file_put", put)
		if hub.PublicFault(err).Code != "FORBIDDEN" {
			t.Fatalf("Agent was allowed to back up Owner files: %v", err)
		}
		saved, err := call[hub.Memory](ctx, owner, "memory_file_put", put)
		requireNoError(t, err)
		get := map[string]any{"project": "demo", "machine": "fixture-mac", "logical_path": path, "version": saved.Version}
		restored, err := call[hub.Memory](ctx, owner, "memory_file_get", get)
		requireNoError(t, err)
		if restored.Version != 1 || restored.Body != "fixture "+path || restored.Key != "fixture-mac/"+path {
			t.Fatalf("unexpected backup identity for %s", path)
		}
		_, err = call[hub.Memory](ctx, worker, "memory_file_get", get)
		if hub.PublicFault(err).Code != "FORBIDDEN" {
			t.Fatalf("Agent restored privileged files: %v", err)
		}
	}
	_, err := call[hub.Memory](ctx, owner, "memory_file_put", map[string]any{
		"project": "demo", "machine": "fixture-mac", "logical_path": "../AGENTS.md", "content": "escape attempt",
	})
	if hub.PublicFault(err).Code != "VALIDATION" {
		t.Fatalf("backup accepted a traversal path: %v", err)
	}
	type exported struct {
		Count int `json:"count"`
	}
	summary, err := call[exported](ctx, owner, "memory_export", map[string]any{"project": "demo", "include_files": true})
	requireNoError(t, err)
	if summary.Count != 5 {
		t.Fatalf("explicit backup export contained %d items", summary.Count)
	}
	_, err = call[exported](ctx, worker, "memory_export", map[string]any{"project": "demo", "include_files": true})
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("Agent could export privileged files: %v", err)
	}
}
