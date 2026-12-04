// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

func TestRuleTemplates_RenderSelectedTaskRulesAndPreserveStaticFiles(t *testing.T) {
	// Given a released project rule and a task-label rule for the same logical path.
	f := newDispatchFixture(t)
	ctx := t.Context()
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	owner, worker := connect(t, server.URL, dispatchOwner), connect(t, server.URL, f.token)
	run := func(name string, params any) {
		t.Helper()
		_, err := call[map[string]any](ctx, owner, name, params)
		requireNoError(t, err)
	}
	run("create_rule_set", map[string]any{"slug": "release", "name": "Release rules",
		"default_vars": map[string]any{"checklist": "standard", "toolchain": "go"}})
	run("set_project_rule_variables", map[string]any{"project": "demo", "name": "Release Desk",
		"expected_revision": 0, "variables": map[string]any{"checklist": "migration", "flags": []string{"audit"}}})
	run("put_rule_file", map[string]any{"rule_set": "release", "logical_path": "release.md", "expected_version": 0,
		"body": "Use {{ toolchain }} in {{ project.name }} ({{ project.key }}) with {{ agent.kind }}."})
	run("put_rule_file", map[string]any{"rule_set": "release", "logical_path": "release.md", "expected_version": 0,
		"applies_to_labels": []string{"db-migration"},
		"body":              "Run {{ checklist | upper }} checks{% for flag in flags %} and {{ flag }}{% endfor %}."})
	run("release_rule_set", map[string]any{"rule_set": "release", "expected_release": 0, "request_id": "publish-task-rules"})
	run("bind_rule_set", map[string]any{"project": "demo", "rule_set": "release"})
	published, err := call[hub.RuleSetDetails](ctx, worker, "get_rule_set", map[string]string{"project": "demo", "rule_set": "release"})
	requireNoError(t, err)
	if len(published.Files) != 1 || len(published.Files[0].AppliesToLabels) != 0 {
		t.Fatalf("project library exposed task-only rules without task scope: %+v", published.Files)
	}
	run("publish_rule", hub.RuleInput{Slug: "literal", Body: "Keep literal {{ examples }} in old rules."})
	run("bind_rule", hub.RuleBinding{Project: "demo", Slug: "literal"})
	create := func(title string, labels ...string) hub.Task {
		t.Helper()
		task, err := call[hub.Task](ctx, worker, "create_task", hub.CreateTaskInput{Project: "demo", RequestID: title,
			TaskDraft: hub.TaskDraft{Title: title, Labels: labels}})
		requireNoError(t, err)
		return task
	}
	matching := create("database-change", "db-migration", "cleanup")
	unrelated := create("docs-change", "documentation")
	f.request(t, "POST", "/projects", dispatchOwner, hub.Project{ID: "private"}, http.StatusOK, nil)
	var foreign hub.Task
	f.request(t, "POST", "/tasks/create", dispatchOwner, hub.CreateTaskInput{Project: "private", RequestID: "private-task",
		TaskDraft: hub.TaskDraft{Title: "Other project migration", Labels: []string{"db-migration"}}}, http.StatusOK, &foreign)
	_, err = call[hub.EffectiveRules](ctx, worker, "get_rules", map[string]string{"project": "demo", "task_id": foreign.ID})
	if hub.PublicFault(err).Code != "NOT_FOUND" {
		t.Fatalf("foreign task could select project rules: %v", err)
	}

	// When an Agent reads static rules, or reads the task-specific rules with the same target.
	read := func(task string) hub.EffectiveRules {
		t.Helper()
		params := map[string]any{"project": "demo", "target": "claude"}
		if task != "" {
			params["task_id"] = task
		}
		out, err := call[hub.EffectiveRules](ctx, worker, "get_rules", params)
		requireNoError(t, err)
		return out
	}
	static, taskRules, other := read(""), read(matching.ID), read(unrelated.ID)

	// Then only the matching task receives the marked appendix, and legacy bytes remain literal.
	if static.Filename != "CLAUDE.md" || !strings.Contains(static.Content, "Use go in Release Desk (demo) with claude_code.") ||
		!strings.Contains(static.Content, "literal {{ examples }}") || strings.Contains(static.Content, "MIGRATION") ||
		other.Digest != static.Digest {
		t.Fatalf("unexpected static and nonmatching task rules: %+v %+v", static, other)
	}
	if !strings.Contains(taskRules.Content, "Run MIGRATION checks and audit.") || taskRules.Digest == static.Digest {
		t.Fatalf("matching task was missing the task-label rule: %+v", taskRules)
	}
	var rest hub.EffectiveRules
	f.request(t, "POST", "/rules/resolve", f.token, map[string]string{"project": "demo", "target": "claude", "task_id": matching.ID},
		http.StatusOK, &rest)
	if rest.Digest != taskRules.Digest {
		t.Fatal("task-scoped REST and MCP resolved different rules")
	}
	resume, err := worker.GetPrompt(ctx, &mcp.GetPromptParams{Name: "hub-resume", Arguments: map[string]string{"task": matching.ID, "target": "claude"}})
	requireNoError(t, err)
	body, err := json.Marshal(resume)
	requireNoError(t, err)
	if !strings.Contains(string(body), "Run MIGRATION checks and audit.") {
		t.Fatalf("task recovery did not attach the task rules: %s", body)
	}
}

func TestRuleTemplates_StrictRenderingUsesAuthorizedRepositoryDefaults(t *testing.T) {
	f := newDispatchFixture(t)
	ctx := t.Context()
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	owner, worker := connect(t, server.URL, dispatchOwner), connect(t, server.URL, f.token)
	var repo hub.RepositoryBinding
	f.request(t, "POST", "/repositories", dispatchOwner,
		hub.RepositoryInput{Project: "demo", Remote: "https://git.example.com/demo/templates.git"}, http.StatusOK, &repo)
	ref := hub.RepositoryRef{Project: "demo", RepositoryID: repo.ID}
	initial := int64(0)
	f.request(t, "POST", "/repositories/branches/sync", dispatchOwner, hub.BranchObservation{RepositoryRef: ref,
		DefaultBranch: "private-main", ExpectedVersion: &initial, Branches: []hub.RepositoryBranch{{Name: "private-main", Commit: strings.Repeat("a", 40)}}}, http.StatusOK, nil)
	policy := hub.RefAccessInput{RepositoryRef: ref, Mode: "restricted", ExpectedVersion: &initial}
	f.request(t, "POST", "/repositories/ref-access", dispatchOwner, policy, http.StatusOK, nil)
	run := func(name string, params any) {
		t.Helper()
		_, err := call[map[string]any](ctx, owner, name, params)
		requireNoError(t, err)
	}
	run("create_rule_set", map[string]any{"slug": "base-ref", "name": "Branch rules"})
	run("put_rule_file", map[string]any{"rule_set": "base-ref", "logical_path": "branch.md", "expected_version": 0, "body": "Start from {{ repo.default_branch }}."})
	run("release_rule_set", map[string]any{"rule_set": "base-ref", "expected_release": 0, "request_id": "initial-branch-rules"})
	run("bind_rule_set", map[string]any{"project": "demo", "repository_id": repo.ID, "rule_set": "base-ref"})
	in := hub.RuleQuery{Project: "demo", RepositoryID: repo.ID}
	_, err := call[hub.EffectiveRules](ctx, worker, "get_rules", in)
	if got := hub.PublicFault(err); got.Code != "RULE_TEMPLATE" || strings.Contains(got.Message, "private-main") {
		t.Fatalf("strict render disclosed a restricted ref or hid the failure: %v", err)
	}
	f.request(t, "POST", "/rules/resolve", f.token, in, http.StatusUnprocessableEntity, nil)
	identity, err := call[hub.IdentityReport](ctx, worker, "whoami", struct{}{})
	requireNoError(t, err)
	next := int64(1)
	policy.ExpectedVersion, policy.Grants = &next, map[string][]string{identity.ID: {"private-main"}}
	f.request(t, "POST", "/repositories/ref-access", dispatchOwner, policy, http.StatusOK, nil)
	result, err := call[hub.EffectiveRules](ctx, worker, "get_rules", in)
	requireNoError(t, err)
	if !strings.Contains(result.Content, "Start from private-main.") {
		t.Fatalf("authorized repository default was not rendered: %q", result.Content)
	}
}
