// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

func TestMCPRuleSet_PublishesImmutableRulesForPinnedAndFollowingProjects(t *testing.T) {
	// Given two projects and a reusable unpublished rule set.
	f := newDispatchFixture(t)
	ctx := t.Context()
	f.request(t, "POST", "/projects", dispatchOwner, hub.Project{ID: "pinned"}, http.StatusOK, nil)
	var pinned hub.IssuedAgent
	f.request(t, "POST", "/agents", dispatchOwner, hub.AgentInput{Project: "pinned", Name: "Pinned reader", Scope: "read"}, http.StatusOK, &pinned)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	owner, follower, pin := connect(t, server.URL, dispatchOwner), connect(t, server.URL, f.token), connect(t, server.URL, pinned.Token)
	_, err := call[map[string]any](ctx, owner, "create_rule_set", map[string]string{"slug": "engineering", "name": "Engineering"})
	requireNoError(t, err)
	draft := map[string]any{"rule_set": "engineering", "logical_path": "git/review.md", "body": "Use the original review checklist.", "expected_version": 0}
	_, err = call[map[string]any](ctx, follower, "put_rule_file", draft)
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("project worker could edit shared drafts: %v", err)
	}
	_, err = call[map[string]any](ctx, owner, "put_rule_file", draft)
	requireNoError(t, err)
	_, err = call[map[string]any](ctx, owner, "put_rule_file", map[string]any{
		"rule_set": "engineering", "logical_path": "editor.md", "target": "cursor", "body": "Use Cursor project context.", "expected_version": 0,
	})
	requireNoError(t, err)
	lookup := func(client *mcp.ClientSession, project, target string) hub.EffectiveRules {
		t.Helper()
		out, err := call[hub.EffectiveRules](ctx, client, "get_rules", hub.RuleQuery{Project: project, Target: target})
		requireNoError(t, err)
		return out
	}
	if got := lookup(follower, "demo", "codex"); got.Content != "" {
		t.Fatalf("unpublished draft was visible: %q", got.Content)
	}
	release := func(expected int, request string) map[string]any {
		t.Helper()
		out, err := call[map[string]any](ctx, owner, "release_rule_set", map[string]any{
			"rule_set": "engineering", "expected_release": expected, "request_id": request,
		})
		requireNoError(t, err)
		return out
	}
	if first := release(0, "release-first"); first["release"] != float64(1) {
		t.Fatalf("expected release 1, got %+v", first)
	}
	for _, binding := range []map[string]any{
		{"project": "demo", "rule_set": "engineering"},
		{"project": "pinned", "rule_set": "engineering", "pinned_release": 1},
	} {
		_, err = call[map[string]any](ctx, owner, "bind_rule_set", binding)
		requireNoError(t, err)
	}
	draft["expected_version"], draft["body"] = 1, "Use the updated review checklist."
	_, err = call[map[string]any](ctx, owner, "put_rule_file", draft)
	requireNoError(t, err)
	_, err = call[map[string]any](ctx, owner, "put_rule_file", draft)
	if hub.PublicFault(err).Code != "VERSION_CONFLICT" {
		t.Fatalf("stale draft edit was accepted: %v", err)
	}
	if got := lookup(follower, "demo", "codex"); !strings.Contains(got.Content, "original review") || strings.Contains(got.Content, "updated review") {
		t.Fatalf("an unpublished edit changed the effective release: %q", got.Content)
	}

	// When the Owner freezes the updated drafts as a new release.
	second, retry := release(1, "release-second"), release(1, "release-second")

	// Then followers advance, pins retain their snapshot, and all renderers use the same publication.
	if second["release"] != float64(2) || retry["release"] != second["release"] {
		t.Fatalf("release replay produced a different revision: %v %v", second, retry)
	}
	for target, filename := range map[string]string{"codex": "AGENTS.md", "claude": "CLAUDE.md", "cursor": ".cursor/rules/mantis.mdc"} {
		t.Run(target, func(t *testing.T) {
			got := lookup(follower, "demo", target)
			if got.Filename != filename || !strings.Contains(got.Content, "updated review") ||
				strings.Contains(got.Content, "original review") || strings.Contains(got.Content, "Cursor project context") != (target == "cursor") {
				t.Fatalf("wrong effective rules: %+v", got)
			}
			var rest hub.EffectiveRules
			f.request(t, "POST", "/rules/resolve", f.token, hub.RuleQuery{Project: "demo", Target: target}, http.StatusOK, &rest)
			if rest.Content != got.Content {
				t.Fatalf("REST and MCP returned different releases for %s", target)
			}
		})
	}
	if got := lookup(pin, "pinned", "codex"); !strings.Contains(got.Content, "original review") || strings.Contains(got.Content, "updated review") {
		t.Fatalf("pinned project did not retain the first release: %q", got.Content)
	}
	resource, err := follower.ReadResource(ctx, &mcp.ReadResourceParams{URI: "hub://project/demo/rules/codex"})
	requireNoError(t, err)
	if len(resource.Contents) != 1 || !strings.Contains(resource.Contents[0].Text, "updated review") {
		t.Fatalf("MCP resource omitted the effective rule set: %+v", resource)
	}
}

func TestMCPRuleSet_ReadsScopedReleasesAndOwnerDrafts(t *testing.T) {
	// Given a project pinned to one release with newer unpublished draft text.
	f := newDispatchFixture(t)
	ctx := t.Context()
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	owner, reader := connect(t, server.URL, dispatchOwner), connect(t, server.URL, f.token)
	invoke := func(tool string, input map[string]any) {
		t.Helper()
		_, err := call[map[string]any](ctx, owner, tool, input)
		requireNoError(t, err)
	}
	invoke("create_rule_set", map[string]any{"slug": "library", "name": "Release library"})
	file := map[string]any{"rule_set": "library", "logical_path": "review.md", "body": "Version one", "expected_version": 0}
	invoke("put_rule_file", file)
	invoke("release_rule_set", map[string]any{"rule_set": "library", "expected_release": 0, "request_id": "first-library-release"})
	invoke("bind_rule_set", map[string]any{"project": "demo", "rule_set": "library", "pinned_release": 1})
	file["body"], file["expected_version"] = "Version two", 1
	invoke("put_rule_file", file)
	invoke("release_rule_set", map[string]any{"rule_set": "library", "expected_release": 1, "request_id": "second-library-release"})
	file["body"], file["expected_version"] = "Unpublished version three", 2
	invoke("put_rule_file", file)

	// When a reader requests the project catalog and the selected release.
	catalog, err := call[[]map[string]any](ctx, reader, "list_rule_sets", map[string]string{"project": "demo"})
	requireNoError(t, err)
	type detail struct {
		Release int                   `json:"release"`
		Files   []hub.RuleFileVersion `json:"files"`
	}
	lookup := map[string]any{"project": "demo", "rule_set": "library"}
	selected, err := call[detail](ctx, reader, "get_rule_set", lookup)
	requireNoError(t, err)

	// Then the project sees its pinned files, while draft editing coordinates stay with the Owner.
	if len(catalog) != 1 || catalog[0]["rule_set"] != "library" || catalog[0]["release"] != float64(1) ||
		selected.Release != 1 || len(selected.Files) != 1 || selected.Files[0].Body != "Version one" {
		t.Fatalf("catalog and published details did not respect the pin: %+v %+v", catalog, selected)
	}
	lookup["release"] = 2
	_, err = call[detail](ctx, reader, "get_rule_set", lookup)
	if hub.PublicFault(err).Code != "NOT_FOUND" {
		t.Fatalf("project reader retrieved a release outside the pin: %v", err)
	}
	_, err = call[detail](ctx, reader, "get_rule_set", map[string]any{"project": "demo", "rule_set": "library", "draft": true})
	if hub.PublicFault(err).Code != "FORBIDDEN" {
		t.Fatalf("project reader could read shared work in progress: %v", err)
	}
	draft, err := call[detail](ctx, owner, "get_rule_set", map[string]any{"rule_set": "library", "draft": true})
	requireNoError(t, err)
	if len(draft.Files) != 1 || draft.Files[0].Version != 3 || draft.Files[0].Body != "Unpublished version three" {
		t.Fatalf("Owner could not read current draft for editing: %+v", draft)
	}
}

func TestMCPRuleSet_AppliesRepositoryTargetAndProjectOverridesInOrder(t *testing.T) {
	// Given a shared global block and portable project and repository layers.
	f := newDispatchFixture(t)
	ctx := t.Context()
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	owner, reader := connect(t, server.URL, dispatchOwner), connect(t, server.URL, f.token)
	run := func(tool string, input map[string]any) {
		t.Helper()
		_, err := call[map[string]any](ctx, owner, tool, input)
		requireNoError(t, err)
	}
	var repo, sibling hub.RepositoryBinding
	f.request(t, "POST", "/repositories", dispatchOwner, hub.RepositoryInput{Project: "demo", Remote: "https://git.example.com/demo/api.git"}, http.StatusOK, &repo)
	f.request(t, "POST", "/repositories", dispatchOwner, hub.RepositoryInput{Project: "demo", Remote: "https://git.example.com/demo/web.git"}, http.StatusOK, &sibling)
	for _, layer := range []struct {
		slug, body string
	}{
		{"shared", "Global standard"},
		{"project", "Project standard"},
		{"checkout", "Repository standard"},
	} {
		run("create_rule_set", map[string]any{"slug": layer.slug, "name": layer.slug, "global": layer.slug == "shared"})
		run("put_rule_file", map[string]any{"rule_set": layer.slug, "logical_path": "review.md", "expected_version": 0, "body": layer.body})
		if layer.slug == "project" {
			run("put_rule_file", map[string]any{"rule_set": layer.slug, "logical_path": "review.md", "expected_version": 0,
				"target": "cursor", "merge_mode": "replace", "body": "Cursor review standard"})
			run("put_rule_file", map[string]any{"rule_set": layer.slug, "logical_path": "remove-me.md", "expected_version": 0, "body": "Retired rule"})
		}
		run("release_rule_set", map[string]any{"rule_set": layer.slug, "expected_release": 0, "request_id": "publish-" + layer.slug})
	}
	run("bind_rule_set", map[string]any{"project": "demo", "rule_set": "project"})
	run("bind_rule_set", map[string]any{"project": "demo", "repository_id": repo.ID, "rule_set": "checkout"})

	// When the owner appends an explicit workspace override and removes a retired block.
	run("put_project_rule_override", map[string]any{"project": "demo", "repository_id": repo.ID, "logical_path": "review.md",
		"expected_version": 0, "body": "Use the local sign-off."})
	run("put_project_rule_override", map[string]any{"project": "demo", "logical_path": "remove-me.md",
		"expected_version": 0, "merge_mode": "remove"})

	// Then only the selected checkout receives its override, after target replacement.
	for _, tc := range []struct {
		repository, target, want string
	}{
		{repo.ID, "codex", "Global standard\n\nProject standard\n\nRepository standard\n\nUse the local sign-off."},
		{repo.ID, "cursor", "Cursor review standard\n\nUse the local sign-off."},
		{sibling.ID, "codex", "Global standard\n\nProject standard"},
	} {
		result, err := call[hub.EffectiveRules](ctx, reader, "get_rules", hub.RuleQuery{Project: "demo", RepositoryID: tc.repository, Target: tc.target})
		requireNoError(t, err)
		if len(result.Blocks) != 1 || !strings.HasSuffix(result.Content, "## review.md\n\n"+tc.want+"\n\n") {
			t.Fatalf("wrong layers for %s/%s: %+v", tc.repository, tc.target, result)
		}
		last := result.Blocks[0].Sources[len(result.Blocks[0].Sources)-1]
		if tc.repository == repo.ID && (last.Layer != "override" || last.RepositoryID != repo.ID || last.Version != 1) {
			t.Fatalf("missing effective checkout override provenance: %+v", last)
		}
	}
}
