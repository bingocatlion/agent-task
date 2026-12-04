// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"net/http"
	"testing"

	"mantis.local/mantis/hub"
)

func TestRuleManagement_ListsBindingsAndOnlyAuthorizedBrowserDrafts(t *testing.T) {
	f := newDispatchFixture(t)
	for _, slug := range []string{"visible", "mcp-only", "private"} {
		f.request(t, "POST", "/rule-sets", dispatchOwner, hub.RuleSetInput{Slug: slug, Name: slug}, http.StatusOK, nil)
	}
	zero, one := 0, 1
	f.request(t, "PUT", "/rule-sets/files", dispatchOwner, hub.RuleFileInput{RuleSet: "visible", LogicalPath: "quality/review.md",
		Body: "Review this release.", ExpectedVersion: &zero}, http.StatusOK, nil)
	f.request(t, "POST", "/rule-sets/releases", dispatchOwner, hub.RuleSetReleaseInput{RuleSet: "visible", ExpectedRelease: &zero,
		RequestID: "rule-management-release"}, http.StatusOK, nil)
	f.request(t, "PUT", "/rule-sets/bindings", dispatchOwner, hub.RuleSetBinding{Project: "demo", RuleSet: "visible", Priority: 4,
		PinnedRelease: &one}, http.StatusOK, nil)
	var planner, reader hub.IssuedAgent
	f.request(t, "POST", "/agents", dispatchOwner, hub.AgentInput{Project: "demo", Name: "Planner", Scope: "write"}, http.StatusOK, &planner)
	f.request(t, "POST", "/agents", dispatchOwner, hub.AgentInput{Project: "demo", Name: "Reader", Scope: "read"}, http.StatusOK, &reader)
	for _, grant := range []struct{ resource, id, action, channel string }{
		{"rule_set", "private", "edit_draft", "rest"},
		{"rule_set", "mcp-only", "edit_draft", "mcp"},
		{"project_rules", "demo", "edit_override", "rest"},
	} {
		f.request(t, "PUT", "/rule-grants", dispatchOwner, map[string]any{"project": "demo", "agent_id": planner.ID,
			"resource": grant.resource, "resource_id": grant.id, "action": grant.action, "channel": grant.channel,
			"enabled": true, "expected_version": 0}, http.StatusOK, nil)
	}
	f.request(t, "PUT", "/rule-overrides", planner.Token, hub.RuleOverrideInput{Project: "demo", LogicalPath: "quality/extra.md",
		Body: "Keep this revision private until editing.", ExpectedVersion: &zero}, http.StatusOK, nil)
	type management struct {
		EditableRuleSets []hub.RuleSetSelection `json:"editable_rule_sets"`
		Bindings         []hub.RuleSetBinding   `json:"bindings"`
		Overrides        []map[string]any       `json:"overrides"`
		CanEditOverrides bool                   `json:"can_edit_overrides"`
	}
	read := func(token string) management {
		t.Helper()
		var out management
		f.request(t, "GET", "/projects/demo/rule-management", token, nil, http.StatusOK, &out)
		return out
	}
	got := read(dispatchOwner)
	if len(got.EditableRuleSets) != 3 || len(got.Bindings) != 1 || got.Bindings[0].Priority != 4 ||
		got.Bindings[0].PinnedRelease == nil || *got.Bindings[0].PinnedRelease != 1 {
		t.Fatalf("Owner cannot read configured library and exact binding: %+v", got)
	}
	got = read(planner.Token)
	if len(got.EditableRuleSets) != 1 || got.EditableRuleSets[0].RuleSet != "private" || !got.CanEditOverrides ||
		len(got.Overrides) != 1 || got.Overrides[0]["logical_path"] != "quality/extra.md" {
		t.Fatalf("Planner catalog escaped its REST grants or omitted its own: %+v", got)
	}
	if _, present := got.Overrides[0]["body"]; present {
		t.Fatal("overview returned raw override bodies")
	}
	got = read(reader.Token)
	if len(got.EditableRuleSets) != 0 || got.CanEditOverrides || len(got.Overrides) != 0 {
		t.Fatalf("read-only identity can discover protected management details: %+v", got)
	}
	f.request(t, "GET", "/projects/other/rule-management", planner.Token, nil, http.StatusForbidden, nil)
}

func TestRuleManagement_RejectsPublishingUnreviewedDrafts(t *testing.T) {
	f := newDispatchFixture(t)
	const slug = "draft-fence"
	f.request(t, "POST", "/rule-sets", dispatchOwner, hub.RuleSetInput{Slug: slug, Name: slug}, http.StatusOK, nil)
	write := func(expected int, body string) {
		t.Helper()
		f.request(t, "PUT", "/rule-sets/files", dispatchOwner, hub.RuleFileInput{RuleSet: slug, LogicalPath: "rules.md", Body: body,
			ExpectedVersion: &expected}, http.StatusOK, nil)
	}
	inspect := func() string {
		t.Helper()
		var draft struct {
			Digest string `json:"draft_digest"`
		}
		f.request(t, "GET", "/rule-sets/"+slug+"?draft=true", dispatchOwner, nil, http.StatusOK, &draft)
		if len(draft.Digest) != 64 {
			t.Fatal("inspected draft has no digest")
		}
		return draft.Digest
	}
	write(0, "Reviewed content.")
	old := inspect()
	write(1, "A different draft was saved on another machine.")
	input := map[string]any{"rule_set": slug, "expected_release": 0, "request_id": "inspected-release", "expected_draft_digest": old}
	f.request(t, "POST", "/rule-sets/releases", dispatchOwner, input, http.StatusConflict, nil)
	input["expected_draft_digest"] = inspect()
	var first, replay hub.RuleSetRelease
	f.request(t, "POST", "/rule-sets/releases", dispatchOwner, input, http.StatusOK, &first)
	write(2, "A third, unpublished draft.")
	f.request(t, "POST", "/rule-sets/releases", dispatchOwner, input, http.StatusOK, &replay)
	if first.Release != 1 || first != replay {
		t.Fatalf("same release request no longer replays its receipt: %+v %+v", first, replay)
	}
}

func TestRuleManagement_ConflictingBindingEditsPreserveTheNewerConfiguration(t *testing.T) {
	f := newDispatchFixture(t)
	zero, one := 0, 1
	f.request(t, "POST", "/rule-sets", dispatchOwner, hub.RuleSetInput{Slug: "ship", Name: "Ship"}, http.StatusOK, nil)
	f.request(t, "PUT", "/rule-sets/files", dispatchOwner, hub.RuleFileInput{RuleSet: "ship", LogicalPath: "rules.md",
		Body: "Review the build.", ExpectedVersion: &zero}, http.StatusOK, nil)
	f.request(t, "POST", "/rule-sets/releases", dispatchOwner, hub.RuleSetReleaseInput{RuleSet: "ship", ExpectedRelease: &zero,
		RequestID: "ship-v1"}, http.StatusOK, nil)
	const path = "/rule-sets/bindings"
	base := hub.RuleSetBinding{Project: "demo", RuleSet: "ship", PinnedRelease: &one, Priority: 5}
	f.request(t, "PUT", path, dispatchOwner, base, http.StatusOK, nil)
	f.request(t, "PUT", path, dispatchOwner, map[string]any{"project": "demo", "rule_set": "ship", "priority": 10,
		"expected_binding": map[string]any{"exists": true, "priority": 5, "pinned_release": 1}}, http.StatusOK, nil)
	f.request(t, "PUT", path, dispatchOwner, map[string]any{"project": "demo", "rule_set": "ship", "priority": 20,
		"expected_binding": map[string]any{"exists": true, "priority": 5, "pinned_release": 1}}, http.StatusConflict, nil)
	f.request(t, "DELETE", path, dispatchOwner, base, http.StatusConflict, nil)
	current := hub.RuleSetBinding{Project: "demo", RuleSet: "ship", Priority: 10}
	f.request(t, "DELETE", path, f.token, current, http.StatusForbidden, nil)
	f.request(t, "DELETE", path, dispatchOwner, current, http.StatusOK, nil)
	var out struct {
		Bindings []hub.RuleSetBinding `json:"bindings"`
	}
	f.request(t, "GET", "/projects/demo/rule-management", dispatchOwner, nil, http.StatusOK, &out)
	if len(out.Bindings) != 0 {
		t.Fatal("removal did not clear the explicit binding")
	}
}
