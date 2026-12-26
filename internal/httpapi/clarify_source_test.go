// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
)

func TestClarificationSourceGatewayPagesOnlyAttachedCheckouts(t *testing.T) {
	legacy, actor := workbenchFixture(t)
	repoA, repoB := t.TempDir(), t.TempDir()
	for i := range 202 {
		writeClarificationFixture(t, repoA, fmt.Sprintf("doc-%03d.md", i), "Local source")
	}
	writeClarificationFixture(t, repoA, ".env", "synthetic configuration")
	if err := os.Mkdir(filepath.Join(repoA, "vendor"), 0o700); err != nil {
		t.Fatal(err)
	}
	const limit = 16 << 10
	longText := strings.Repeat("a", limit-1) + "项目说明\n"
	writeClarificationFixture(t, repoB, "README.md", longText)
	writeClarificationFixture(t, repoB, "thumbnail.bin", "\x00fixture")
	h := &agentToolGateway{deps: legacy.deps}
	api := gin.New()
	api.POST("/mcp/:token", h.ServeHTTP)
	session := &AgentToolSession{
		User: actor, UserID: actor.ID, Mode: AgentToolClarify, ProjectID: "workbench", ctx: t.Context(),
		clarifyRepos: map[string]string{"team/project-z": repoB, "team/project-a": repoA},
	}
	if err := agentToolSessions.create(session); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(session.Close)
	send := func(method string, params any) json.RawMessage {
		t.Helper()
		body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
		if err != nil {
			t.Fatal(err)
		}
		res := httptest.NewRecorder()
		api.ServeHTTP(res, httptest.NewRequest(http.MethodPost, "/mcp/"+session.Token, bytes.NewReader(body)))
		var reply struct {
			Result json.RawMessage
			Error  *agentToolRPCError
		}
		if res.Code != http.StatusOK || json.Unmarshal(res.Body.Bytes(), &reply) != nil || reply.Error != nil {
			t.Fatalf("request %s failed with HTTP %d: %s", method, res.Code, res.Body)
		}
		return reply.Result
	}
	call := func(name string, args map[string]any, wantError bool) string {
		t.Helper()
		raw := send("tools/call", map[string]any{"name": name, "arguments": args})
		var result struct {
			IsError bool
			Content []struct{ Text string }
		}
		if err := json.Unmarshal(raw, &result); err != nil || len(result.Content) != 1 || result.IsError != wantError {
			t.Fatalf("%s unexpected tool result: %s", name, raw)
		}
		return result.Content[0].Text
	}
	const listTool, readTool = "clarify_list_files", "clarify_read_file"
	var catalog struct {
		Tools []struct{ Name string }
	}
	if err := json.Unmarshal(send("tools/list", nil), &catalog); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{listTool, readTool} {
		if !slices.ContainsFunc(catalog.Tools, func(tool struct{ Name string }) bool { return tool.Name == name }) {
			t.Fatalf("clarification catalog is missing %s", name)
		}
	}

	repositories := call(listTool, map[string]any{}, false)
	var refs []string
	if err := json.Unmarshal([]byte(repositories), &refs); err != nil || !slices.Equal(refs, []string{"team/project-a", "team/project-z"}) {
		t.Fatalf("unexpected attached repositories: %s", repositories)
	}
	type directoryPage struct {
		Entries    []string
		NextOffset int
	}
	var first, second directoryPage
	if err := json.Unmarshal([]byte(call(listTool, map[string]any{"repository": "team/project-a"}, false)), &first); err != nil {
		t.Fatal(err)
	}
	if len(first.Entries) != 200 || first.NextOffset != 200 || first.Entries[0] != "doc-000.md" {
		t.Fatalf("unexpected first directory page: %d entries, next offset %d", len(first.Entries), first.NextOffset)
	}
	if err := json.Unmarshal([]byte(call(listTool, map[string]any{"repository": "team/project-a", "offset": first.NextOffset}, false)), &second); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(second.Entries, []string{"doc-200.md", "doc-201.md"}) || second.NextOffset != 0 ||
		slices.Contains(first.Entries, ".env") || slices.Contains(first.Entries, "vendor/") {
		t.Fatalf("unexpected page boundary or hidden entries: %+v", second)
	}

	type textPage struct {
		Text       string
		NextOffset int
	}
	var head, tail textPage
	if err := json.Unmarshal([]byte(call(readTool, map[string]any{"repository": "team/project-z", "path": "README.md"}, false)), &head); err != nil {
		t.Fatal(err)
	}
	if head.NextOffset != limit+2 || len(head.Text) != head.NextOffset || !utf8.ValidString(head.Text) {
		t.Fatalf("invalid UTF-8 continuation offset %d", head.NextOffset)
	}
	if err := json.Unmarshal([]byte(call(readTool, map[string]any{"repository": "team/project-z", "path": "README.md", "offset": head.NextOffset}, false)), &tail); err != nil {
		t.Fatal(err)
	}
	if head.Text+tail.Text != longText || tail.NextOffset != 0 {
		t.Fatal("continuing the read did not reconstruct the original source")
	}
	for _, invalid := range []struct {
		tool string
		args map[string]any
		want string
	}{
		{listTool, map[string]any{"repository": "team/unattached"}, "not in the analysis scope"},
		{listTool, map[string]any{"repository": "team/project-a", "offset": 4096}, "listing limit reached"},
		{readTool, map[string]any{"repository": "team/project-a", "path": ".env"}, "not available"},
		{readTool, map[string]any{"repository": "team/project-z", "path": "README.md", "offset": -1}, "invalid offset"},
		{readTool, map[string]any{"repository": "team/project-z", "path": "thumbnail.bin"}, "readable text"},
	} {
		if got := call(invalid.tool, invalid.args, true); !strings.Contains(got, invalid.want) {
			t.Fatalf("%s rejected with %q, want %q", invalid.tool, got, invalid.want)
		}
	}
}

func writeClarificationFixture(t *testing.T, root, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}
