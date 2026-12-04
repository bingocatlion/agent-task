// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	"mantis.local/mantis/hub"
)

func TestRuleDeliveryMCP_FilesAndMergedFormatsUseTheSamePublishedSource(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	owner, reader := connect(t, server.URL, dispatchOwner), connect(t, server.URL, f.token)
	invoke := func(name string, input any) {
		t.Helper()
		_, err := call[map[string]any](ctx, owner, name, input)
		requireNoError(t, err)
	}
	invoke("create_rule_set", map[string]any{"slug": "review", "name": "Review", "global": true})
	invoke("put_rule_file", map[string]any{"rule_set": "review", "logical_path": "review.md", "expected_version": 0,
		"apply_mode": "globs", "globs": []string{"src/**/*.go", "src/**/*.go"}, "body": "Review interfaces."})
	invoke("release_rule_set", map[string]any{"rule_set": "review", "expected_release": 0, "request_id": "publish-review"})
	params := hub.RuleQuery{Project: "demo", Target: "claude"}
	merged, err := call[hub.EffectiveRules](ctx, reader, "get_rules", params)
	requireNoError(t, err)
	if len(merged.Files) != 0 || !strings.Contains(merged.Content, "Review interfaces.") ||
		strings.Count(merged.Content, "src/**/*.go") != 1 {
		t.Fatalf("merged preview missing source scope or collapsed glob: %+v", merged)
	}
	params.Format = "files"
	output, err := call[hub.EffectiveRules](ctx, reader, "get_rules", params)
	requireNoError(t, err)
	if output.Digest != hub.RuleFilesDigest(output.Files) || len(output.Files) != 2 || output.Filename != "CLAUDE.md" ||
		output.Content != "" || len(output.Blocks) != 1 || len(output.Blocks[0].Sources) != 1 ||
		output.Blocks[0].Sources[0].ApplyMode != "globs" || output.Blocks[0].Sources[0].Release != 1 {
		t.Fatalf("native manifest does not preserve the release and scope: %+v", output)
	}
}
