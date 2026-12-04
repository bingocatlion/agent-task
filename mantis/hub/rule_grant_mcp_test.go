// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

func TestRuleGrant_PlannerWritesOnlyTheGrantedObjectAndChannel(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	manager, planner := connect(t, server.URL, dispatchOwner), connect(t, server.URL, f.token)
	identity, err := call[hub.IdentityReport](ctx, planner, "whoami", struct{}{})
	requireNoError(t, err)
	for _, slug := range []string{"review", "private"} {
		f.request(t, "POST", "/rule-sets", dispatchOwner, hub.RuleSetInput{Slug: slug, Name: slug}, http.StatusOK, nil)
	}
	discover := func(tool string) bool {
		t.Helper()
		names, err := planner.ListTools(ctx, &mcp.ListToolsParams{})
		requireNoError(t, err)
		return slices.ContainsFunc(names.Tools, func(item *mcp.Tool) bool { return item.Name == tool })
	}
	if discover("put_rule_file") || discover("put_project_rule_override") {
		t.Fatal("legacy worker scope already exposes rule editing")
	}
	setGrant := func(resource, id, action, channel string, enabled bool, revision int) {
		t.Helper()
		got, err := call[map[string]any](ctx, manager, "admin_put_rule_grant", map[string]any{
			"project": "demo", "agent_id": identity.ID, "resource": resource, "resource_id": id, "action": action,
			"channel": channel, "enabled": enabled, "expected_version": revision,
		})
		requireNoError(t, err)
		if got["version"] != float64(revision+1) {
			t.Fatalf("grant revision mismatch: %+v", got)
		}
	}
	setGrant("rule_set", "review", "edit_draft", "mcp", true, 0)
	setGrant("project_rules", "demo", "edit_override", "rest", true, 0)
	if !discover("put_rule_file") || discover("put_project_rule_override") || discover("release_rule_set") {
		t.Fatal("tool discovery did not reflect the granted channel and action")
	}
	draft := map[string]any{"rule_set": "review", "logical_path": "checklist.md", "expected_version": 0, "body": "Review the build report."}
	f.request(t, "PUT", "/rule-sets/files", f.token, draft, http.StatusForbidden, nil)
	out, err := call[hub.RuleFileVersion](ctx, planner, "put_rule_file", draft)
	requireNoError(t, err)
	if out.Version != 1 || out.Author != identity.ID {
		t.Fatalf("authorized draft did not record its editor: %+v", out)
	}
	details, err := call[hub.RuleSetDetails](ctx, planner, "get_rule_set", map[string]any{"project": "demo", "rule_set": "review", "draft": true})
	requireNoError(t, err)
	if len(details.Files) != 1 || details.Files[0].Body != draft["body"] {
		t.Fatalf("planner could not review the granted draft: %+v", details)
	}
	draft["rule_set"] = "private"
	_, err = call[hub.RuleFileVersion](ctx, planner, "put_rule_file", draft)
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("grant allowed editing a different rule set: %v", err)
	}
	override := map[string]any{"project": "demo", "expected_version": 0, "logical_path": "override.md", "body": "Use the team checklist."}
	f.request(t, "PUT", "/rule-overrides", f.token, override, http.StatusOK, nil)
	var currentOverride hub.RuleOverride
	f.request(t, "POST", "/rule-overrides/get", f.token, map[string]string{"project": "demo", "logical_path": "override.md"},
		http.StatusOK, &currentOverride)
	if currentOverride.Version != 1 || currentOverride.Body != override["body"] {
		t.Fatalf("planner could not retrieve the editable override revision: %+v", currentOverride)
	}
	_, err = call[hub.RuleOverride](ctx, planner, "put_project_rule_override", override)
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("REST-only grant allowed MCP write: %v", err)
	}
	_, err = call[hub.RuleSetRelease](ctx, planner, "release_rule_set", map[string]any{"rule_set": "review", "expected_release": 0, "request_id": "forbidden-release"})
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("draft editor could publish a release: %v", err)
	}
	setGrant("rule_set", "review", "edit_draft", "mcp", false, 1)
	if discover("put_rule_file") {
		t.Fatal("revoked draft tool remains discoverable")
	}
	draft["rule_set"], draft["expected_version"], draft["body"] = "review", 1, "Attempt after revocation."
	_, err = call[hub.RuleFileVersion](ctx, planner, "put_rule_file", draft)
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("cached tool bypassed revoked grant: %v", err)
	}
	_, err = call[hub.RuleSetDetails](ctx, planner, "get_rule_set", map[string]any{"project": "demo", "rule_set": "review", "draft": true})
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("revoked planner could still read the draft: %v", err)
	}
}
