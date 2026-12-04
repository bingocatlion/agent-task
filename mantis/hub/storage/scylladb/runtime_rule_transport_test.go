// SPDX-License-Identifier: GPL-3.0-only
package scylladb_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/scylladb"
)

type ruleSessionAuth string

type ruleRuntimeFixture struct{ *scylladb.TenantStore }

func (s ruleRuntimeFixture) Identity(context.Context) (storage.Identity, error) {
	return storage.Identity{Engine: "scylladb"}, nil
}

func (s ruleRuntimeFixture) TaskClaims() storage.TaskClaims   { return s.TenantStore }
func (s ruleRuntimeFixture) TaskLeases() storage.TaskLeases   { return s.TenantStore }
func (s ruleRuntimeFixture) TaskReviews() storage.TaskReviews { return s.TenantStore }

func (token ruleSessionAuth) RoundTrip(request *http.Request) (*http.Response, error) {
	req := request.Clone(request.Context())
	req.Header.Set("Authorization", "Bearer "+string(token))
	return http.DefaultTransport.RoundTrip(req)
}

func TestScyllaRulePublishing_UsesSharedRESTAndMCP(t *testing.T) {
	const tenant = "rule-tenant"
	const owner = "test-scylla-owner-for-rule-publication"
	const worker = "test-scylla-agent-for-rule-publication"
	ctx := t.Context()
	store := scylladb.NewRulePublishingTestStore()
	runtime, err := hub.NewTeamTaskRuntime(ctx, ruleRuntimeFixture{store}, tenant, owner, "")
	if err != nil {
		t.Fatal(err)
	}
	project := storage.ProjectKey{Tenant: tenant, Project: "delivery"}
	if _, err := store.CreateRuntimeProject(ctx, project, owner, "done"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: project,
		OwnerCredential: owner, Credential: worker, ID: "builder", Name: "Builder", Scope: "write"}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(runtime.Handler())
	t.Cleanup(server.Close)
	rest := func(method, path, credential string, input, out any, status int) {
		t.Helper()
		raw, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, method, server.URL+hub.APIPrefix+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+credential)
		req.Header.Set("Content-Type", "application/json")
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != status {
			t.Fatalf("%s %s returned %d, want %d", method, path, resp.StatusCode, status)
		}
		if out != nil {
			if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
				t.Fatal(err)
			}
		}
	}
	connect := func(token string) *mcp.ClientSession {
		t.Helper()
		client := mcp.NewClient(&mcp.Implementation{Name: "scylla-rule-publication-fixture", Version: "1"}, nil)
		session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: server.URL + "/mcp",
			DisableStandaloneSSE: true, HTTPClient: &http.Client{Transport: ruleSessionAuth(token)}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = session.Close() })
		return session
	}
	ownerSession, agentSession := connect(owner), connect(worker)
	for _, session := range []*mcp.ClientSession{ownerSession, agentSession} {
		tools, err := session.ListTools(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"create_rule_set", "put_rule_file", "release_rule_set", "bind_rule_set", "unbind_rule_set",
			"get_project_rule_variables", "set_project_rule_variables", "get_project_rule_override", "put_project_rule_override",
			"admin_put_rule_grant", "admin_list_rule_grants", "publish_rule", "bind_rule"} {
			has := slices.ContainsFunc(tools.Tools, func(tool *mcp.Tool) bool { return tool.Name == name })
			if has != (session == ownerSession) {
				t.Fatalf("wrong discovery scope for %s", name)
			}
		}
		for _, name := range []string{"list_rule_sets", "get_rule_set", "get_rules"} {
			if !slices.ContainsFunc(tools.Tools, func(tool *mcp.Tool) bool { return tool.Name == name }) {
				t.Fatalf("missing scoped rule catalog tool %s", name)
			}
		}
	}
	rest(http.MethodPost, "/rule-sets", owner, storage.RuleSetInput{Slug: "team", Name: "Team rules", Global: true,
		DefaultVars: map[string]any{"suite": "baseline"}}, nil, http.StatusOK)
	zero := 0
	file := storage.RuleFileInput{RuleSet: "team", LogicalPath: "AGENTS.md", Body: "Run the contract suite.", ExpectedVersion: &zero}
	rest(http.MethodPut, "/rule-sets/files", worker, file, nil, http.StatusForbidden)
	rest(http.MethodPut, "/rule-sets/files", owner, file, nil, http.StatusOK)
	labeled := storage.RuleFileInput{RuleSet: "team", LogicalPath: "verification.md", ExpectedVersion: &zero,
		Body: "Incident uses {{ suite }} on {{ agent.kind }} in {{ project.name }}.", AppliesToLabels: []string{"incident"}}
	rest(http.MethodPut, "/rule-sets/files", owner, labeled, nil, http.StatusOK)
	var draft storage.RuleSetDetails
	rest(http.MethodGet, "/rule-sets/team?draft=true", owner, nil, &draft, http.StatusOK)
	if len(draft.Files) != 2 || draft.DraftDigest == "" {
		t.Fatalf("missing draft digest: %+v", draft)
	}
	request := storage.RuleSetReleaseInput{RuleSet: "team", ExpectedRelease: &zero, ExpectedDraft: draft.DraftDigest, RequestID: "publish-team"}
	result, err := ownerSession.CallTool(ctx, &mcp.CallToolParams{Name: "release_rule_set", Arguments: request})
	if err != nil || result.IsError {
		t.Fatalf("MCP publication failed: %+v %v", result, err)
	}
	body, err := json.Marshal(result.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	var published struct{ Data storage.RuleSetRelease }
	if err := json.Unmarshal(body, &published); err != nil || published.Data.Release != 1 {
		t.Fatalf("MCP publication returned the wrong release: %+v %v", published, err)
	}
	var replayed storage.RuleSetRelease
	rest(http.MethodPost, "/rule-sets/releases", owner, request, &replayed, http.StatusOK)
	if !reflect.DeepEqual(replayed, published.Data) {
		t.Fatalf("REST did not replay the result from MCP: %+v", replayed)
	}
	rest(http.MethodGet, "/rule-sets/team?release=1", worker, nil, nil, http.StatusForbidden)
	rest(http.MethodGet, "/rule-sets/team?project=delivery&draft=true", worker, nil, nil, http.StatusForbidden)
	rest(http.MethodGet, "/rule-sets/team?project=outside", worker, nil, nil, http.StatusForbidden)
	pin := 1
	binding := storage.RuleSetBinding{Project: project.Project, RuleSet: "team", PinnedRelease: &pin, Priority: 12,
		Expected: &storage.RuleSetBindingExpectation{}}
	rest(http.MethodPut, "/rule-sets/bindings", worker, binding, nil, http.StatusForbidden)
	bound, err := ownerSession.CallTool(ctx, &mcp.CallToolParams{Name: "bind_rule_set", Arguments: binding})
	if err != nil || bound.IsError {
		t.Fatalf("MCP rule binding failed: %+v %v", bound, err)
	}
	rest(http.MethodPut, "/rule-sets/bindings", owner, binding, nil, http.StatusConflict)
	var management storage.RuleManagement
	rest(http.MethodGet, "/projects/delivery/rule-management", owner, nil, &management, http.StatusOK)
	if len(management.Bindings) != 1 || management.Bindings[0].PinnedRelease == nil ||
		*management.Bindings[0].PinnedRelease != pin || management.Bindings[0].Priority != binding.Priority ||
		!management.CanEditOverrides {
		t.Fatalf("owner cannot inspect the current binding: %+v", management)
	}
	rest(http.MethodGet, "/projects/delivery/rule-management", worker, nil, &management, http.StatusOK)
	if len(management.Bindings) != 0 || len(management.EditableRuleSets) != 0 || len(management.PublishedRuleSets) != 1 {
		t.Fatalf("worker received management data beyond its published catalog: %+v", management)
	}
	var scoped storage.RuleSetDetails
	rest(http.MethodGet, "/rule-sets/team?project=delivery&release=1", worker, nil, &scoped, http.StatusOK)
	if scoped.Priority != binding.Priority || scoped.Release != pin || len(scoped.Files) != 1 || scoped.Files[0].Body != file.Body {
		t.Fatalf("agent's scoped release did not use the binding: %+v", scoped)
	}
	got, err := agentSession.CallTool(ctx, &mcp.CallToolParams{Name: "get_rule_set",
		Arguments: storage.RuleSetQuery{RuleSetScope: storage.RuleSetScope{Project: project.Project}, RuleSet: "team"}})
	if err != nil || got.IsError {
		t.Fatalf("MCP scoped read failed: %+v %v", got, err)
	}

	var sets []storage.RuleSetSelection
	rest(http.MethodGet, "/rule-sets", owner, nil, &sets, http.StatusOK)
	if len(sets) != 1 || sets[0].Release != 1 {
		t.Fatalf("owner catalog has the wrong release: %+v", sets)
	}
	var assigned hub.Task
	rest(http.MethodPost, "/tasks/create", worker, hub.CreateTaskInput{Project: project.Project, RequestID: "labeled-transport-task",
		TaskDraft: hub.TaskDraft{Title: "Review an incident", Labels: []string{"incident"}}}, &assigned, http.StatusOK)
	query := hub.RuleQuery{Project: project.Project, TaskID: assigned.ID, Target: "cursor"}
	composed, err := agentSession.CallTool(ctx, &mcp.CallToolParams{Name: "get_rules", Arguments: query})
	if err != nil || composed.IsError {
		t.Fatalf("MCP task rendering failed: %+v %v", composed, err)
	}
	raw, err := json.Marshal(composed.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	var fromMCP struct{ Data hub.EffectiveRules }
	if err := json.Unmarshal(raw, &fromMCP); err != nil {
		t.Fatal(err)
	}
	var fromREST hub.EffectiveRules
	rest(http.MethodPost, "/rules/resolve", worker, query, &fromREST, http.StatusOK)
	const rendered = "Incident uses baseline on cursor in delivery."
	if fromREST.Filename != ".cursor/rules/mantis.mdc" || fromREST.Digest == "" ||
		fromREST.Digest != fromMCP.Data.Digest || !strings.Contains(fromREST.Content, rendered) ||
		!strings.Contains(fromREST.Content, "alwaysApply: true") {
		t.Fatalf("REST and MCP did not render the same task rules: %+v %+v", fromREST, fromMCP.Data)
	}
	projectRules, err := agentSession.ReadResource(ctx, &mcp.ReadResourceParams{URI: "hub://project/delivery/rules/cursor"})
	if err != nil || len(projectRules.Contents) != 1 || !strings.Contains(projectRules.Contents[0].Text, file.Body) ||
		strings.Contains(projectRules.Contents[0].Text, "Incident uses") {
		t.Fatalf("project resource leaked task rules or omitted the base rule: %+v %v", projectRules, err)
	}
	if _, err := agentSession.ReadResource(ctx, &mcp.ReadResourceParams{URI: "hub://project/private/rules/cursor"}); err == nil {
		t.Fatal("MCP resource allowed a different project")
	}
	for name, args := range map[string]map[string]string{
		"hub-start":  {"target": "cursor"},
		"hub-resume": {"task": assigned.ID, "target": "cursor"},
	} {
		prompt, err := agentSession.GetPrompt(ctx, &mcp.GetPromptParams{Name: name, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(prompt)
		if err != nil {
			t.Fatal(err)
		}
		want := "team@1"
		if name == "hub-resume" {
			want = rendered
		}
		if !strings.Contains(string(body), want) {
			t.Fatalf("prompt %s omitted %q: %s", name, want, body)
		}
	}
	query.Format = "files"
	rest(http.MethodPost, "/rules/resolve", worker, query, nil, http.StatusBadRequest)
	var manifest hub.EffectiveRules
	rest(http.MethodPost, "/rules/resolve", worker, hub.RuleQuery{Project: project.Project, Target: "claude",
		Format: "files", ClaudeMode: "import"}, &manifest, http.StatusOK)
	if len(manifest.Files) != 2 || manifest.Files[0].Filename != ".hub/rules/claude.md" || manifest.Files[1].Filename != "CLAUDE.md" {
		t.Fatalf("wrong Claude rule manifest: %+v", manifest.Files)
	}

	variables := storage.ProjectRuleVariablesInput{Project: project.Project, Name: "Launch Desk", ExpectedRevision: &zero,
		Variables: map[string]any{"suite": "hardened"}}
	rest(http.MethodPut, "/rule-variables", worker, variables, nil, http.StatusForbidden)
	varEdited, err := ownerSession.CallTool(ctx, &mcp.CallToolParams{Name: "set_project_rule_variables", Arguments: variables})
	if err != nil || varEdited.IsError {
		t.Fatalf("MCP project variable update failed: %+v %v", varEdited, err)
	}
	rest(http.MethodPut, "/rule-variables", owner, variables, nil, http.StatusConflict)
	var current storage.ProjectRuleVariables
	rest(http.MethodGet, "/projects/delivery/rule-variables", owner, nil, &current, http.StatusOK)
	if current.Revision != 1 || current.Name != variables.Name || current.Variables["suite"] != "hardened" {
		t.Fatalf("REST did not return the MCP update: %+v", current)
	}

	bindingRepo, err := store.LinkRuntimeRepository(ctx, project, owner,
		storage.RuntimeRepository{ID: "shared-repo", Project: project.Project, Remote: "example.test/team/repo", OpenSpecRoot: "openspec"})
	if err != nil {
		t.Fatal(err)
	}
	override := storage.RuleOverrideInput{Project: project.Project, LogicalPath: labeled.LogicalPath, Target: "all",
		MergeMode: "replace", Body: "Current suite is {{ suite }}.", ExpectedVersion: &zero}
	rest(http.MethodPut, "/rule-overrides", worker, override, nil, http.StatusForbidden)
	rest(http.MethodPut, "/rule-overrides", owner, override, nil, http.StatusOK)
	var patched hub.EffectiveRules
	rest(http.MethodPost, "/rules/resolve", worker, hub.RuleQuery{Project: project.Project, Target: "cursor"}, &patched, http.StatusOK)
	if !strings.Contains(patched.Content, "Current suite is hardened.") {
		t.Fatalf("published project render ignored its override or variables: %s", patched.Content)
	}
	override.RepositoryID, override.MergeMode, override.Body = bindingRepo.ID, "remove", ""
	removed, err := ownerSession.CallTool(ctx, &mcp.CallToolParams{Name: "put_project_rule_override", Arguments: override})
	if err != nil || removed.IsError {
		t.Fatalf("MCP repository override failed: %+v %v", removed, err)
	}
	rest(http.MethodPut, "/rule-overrides", owner, override, nil, http.StatusConflict)
	overrideQuery := storage.RuleOverrideQuery{Project: project.Project, RepositoryID: bindingRepo.ID, LogicalPath: override.LogicalPath}
	rest(http.MethodPost, "/rule-overrides/get", worker, overrideQuery, nil, http.StatusForbidden)
	var storedOverride storage.RuleOverride
	rest(http.MethodPost, "/rule-overrides/get", owner, overrideQuery, &storedOverride, http.StatusOK)
	if storedOverride.ExpectedVersion == nil || *storedOverride.ExpectedVersion != 1 || storedOverride.MergeMode != "remove" {
		t.Fatalf("REST did not return the versioned removal: %+v", storedOverride)
	}
	repoQuery := hub.RuleQuery{Project: project.Project, RepositoryID: bindingRepo.ID, Target: "cursor"}
	rest(http.MethodPost, "/rules/resolve", worker, repoQuery, &patched, http.StatusOK)
	if strings.Contains(patched.Content, "Current suite") || strings.Contains(patched.Content, "Incident uses") {
		t.Fatalf("the repository override did not remove the static rule: %s", patched.Content)
	}
	repoQuery.TaskID = assigned.ID
	rest(http.MethodPost, "/rules/resolve", worker, repoQuery, &patched, http.StatusOK)
	if !strings.Contains(patched.Content, "Incident uses hardened on cursor in Launch Desk.") || strings.Contains(patched.Content, "Current suite") {
		t.Fatalf("task-label rule did not take precedence after applying the repository override: %s", patched.Content)
	}

	enabled, disabled, start, firstGrantVersion := true, false, int64(0), int64(1)
	delegate := storage.RuleGrantInput{RuleGrantActor: storage.RuleGrantActor{Project: project.Project, AgentID: "builder"},
		Resource: storage.RuleSetResource, ResourceID: "team", Action: storage.EditRuleDraft, Channel: storage.CredentialChannelMCP,
		Enabled: &enabled, ExpectedVersion: &start}
	rest(http.MethodPut, "/rule-grants", worker, delegate, nil, http.StatusForbidden)
	result, err = ownerSession.CallTool(ctx, &mcp.CallToolParams{Name: "admin_put_rule_grant", Arguments: delegate})
	if err != nil || result.IsError {
		t.Fatalf("MCP admin grant failed: %+v %v", result, err)
	}
	var grants []storage.RuleGrant
	rest(http.MethodGet, "/projects/delivery/agents/builder/rule-grants", owner, nil, &grants, http.StatusOK)
	if len(grants) != 1 || !grants[0].Enabled || grants[0].Version != 1 {
		t.Fatalf("REST did not read the new MCP grant: %+v", grants)
	}
	checkDiscovery := func(want bool) {
		t.Helper()
		tools, err := agentSession.ListTools(ctx, nil)
		if err != nil || slices.ContainsFunc(tools.Tools, func(tool *mcp.Tool) bool { return tool.Name == "put_rule_file" }) != want {
			t.Fatalf("wrong delegated tool discovery, want=%t: %+v %v", want, tools, err)
		}
	}
	checkDiscovery(true)
	file.Body, file.ExpectedVersion = "Delegated draft update.", &pin
	rest(http.MethodPut, "/rule-sets/files", worker, file, nil, http.StatusForbidden)
	result, err = agentSession.CallTool(ctx, &mcp.CallToolParams{Name: "put_rule_file", Arguments: file})
	if err != nil || result.IsError {
		t.Fatalf("MCP failed to edit the authorized draft: %+v %v", result, err)
	}
	delegate.Enabled, delegate.ExpectedVersion = &disabled, &firstGrantVersion
	rest(http.MethodPut, "/rule-grants", owner, delegate, nil, http.StatusOK)
	checkDiscovery(false)
	result, err = agentSession.CallTool(ctx, &mcp.CallToolParams{Name: "put_rule_file", Arguments: file})
	if err != nil || !result.IsError || len(result.Content) != 1 {
		t.Fatalf("an enumerated MCP tool call was not fenced after revocation: %+v %v", result, err)
	}
	denial, ok := result.Content[0].(*mcp.TextContent)
	if !ok || !strings.Contains(denial.Text, "FORBIDDEN") {
		t.Fatalf("wrong MCP denial: %+v", result)
	}

	const literal = "Keep {{ examples }} literal."
	legacyInput := hub.RuleInput{Slug: "checklist", Body: literal}
	rest(http.MethodPost, "/rules", worker, legacyInput, nil, http.StatusForbidden)
	var initialLegacy hub.Rule
	rest(http.MethodPost, "/rules", owner, legacyInput, &initialLegacy, http.StatusOK)
	if initialLegacy.Version != 1 || initialLegacy.Body != literal {
		t.Fatalf("REST did not publish the original literal rule: %+v", initialLegacy)
	}
	result, err = ownerSession.CallTool(ctx, &mcp.CallToolParams{Name: "publish_rule",
		Arguments: hub.RuleInput{Slug: legacyInput.Slug, Body: "New checklist text."}})
	if err != nil || result.IsError {
		t.Fatalf("MCP legacy publication failed: %+v %v", result, err)
	}
	legacyBinding := hub.RuleBinding{Project: project.Project, Slug: legacyInput.Slug, Version: &initialLegacy.Version}
	result, err = ownerSession.CallTool(ctx, &mcp.CallToolParams{Name: "bind_rule", Arguments: legacyBinding})
	if err != nil || result.IsError {
		t.Fatalf("MCP legacy binding failed: %+v %v", result, err)
	}
	rest(http.MethodPost, "/rules/resolve", worker, hub.RuleQuery{Project: project.Project}, &patched, http.StatusOK)
	position := strings.Index(patched.Content, literal)
	modern := strings.Index(patched.Content, "Current suite is hardened.")
	if len(patched.Rules) != 1 || patched.Rules[0].Version != 1 || position < 0 || modern <= position {
		t.Fatalf("legacy text did not precede modern rule blocks: %+v", patched)
	}
	var identity hub.IdentityReport
	rest(http.MethodGet, "/whoami", worker, nil, &identity, http.StatusOK)
	if !slices.Equal(identity.RuleVersions, []hub.RuleVersionReference{{Slug: legacyInput.Slug, Version: 1}}) {
		t.Fatalf("REST identity did not return legacy hints: %+v", identity.RuleVersions)
	}
	prompt, err := agentSession.GetPrompt(ctx, &mcp.GetPromptParams{Name: "hub-start", Arguments: map[string]string{}})
	if err != nil {
		t.Fatal(err)
	}
	startup, err := json.Marshal(prompt)
	if err != nil || !strings.Contains(string(startup), "checklist@1") ||
		!strings.Contains(string(startup), "team@1") || strings.Contains(string(startup), literal) {
		t.Fatalf("startup did not return both rule versions without bodies: %s %v", startup, err)
	}

	const observer = "test-scylla-observer-for-rule-sync"
	if _, _, err := store.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: project,
		OwnerCredential: owner, Credential: observer, ID: "observer", Name: "Observer", Scope: "read"}); err != nil {
		t.Fatal(err)
	}
	syncScope := storage.RuleSyncScope{Project: project.Project, Machine: "build-mac", WorkspaceID: strings.Repeat("b", 64), Target: "claude", ClaudeMode: "import"}
	rest(http.MethodPost, "/rules/resolve", worker, hub.RuleQuery{Project: project.Project, Target: syncScope.Target,
		ClaudeMode: syncScope.ClaudeMode, Format: "files"}, &patched, http.StatusOK)
	var workspace storage.RuleSyncStatus
	rest(http.MethodPost, "/rules/workspaces/status", worker, syncScope, &workspace, http.StatusOK)
	if workspace.State != "unreported" || workspace.CurrentDigest != patched.Digest || len(patched.Files) < 2 {
		t.Fatalf("workspace digest differs from the generated Claude files: %+v", workspace)
	}
	report := storage.RuleSyncReport{RuleSyncScope: syncScope, ExpectedRevision: &start,
		RequestID: "transport-sync", ManifestDigest: workspace.CurrentDigest}
	rest(http.MethodPost, "/rules/workspaces/sync", observer, report, nil, http.StatusForbidden)
	observerSession := connect(observer)
	catalog, err := observerSession.ListTools(ctx, nil)
	if err != nil || !slices.ContainsFunc(catalog.Tools, func(tool *mcp.Tool) bool { return tool.Name == "get_rule_sync_status" }) ||
		slices.ContainsFunc(catalog.Tools, func(tool *mcp.Tool) bool { return tool.Name == "report_rule_sync" }) {
		t.Fatalf("read-only discovery exposed wrong sync operations: %+v %v", catalog, err)
	}
	result, err = agentSession.CallTool(ctx, &mcp.CallToolParams{Name: "report_rule_sync", Arguments: report})
	if err != nil || result.IsError {
		t.Fatalf("agent confirmation through the shared MCP tool failed: %+v %v", result, err)
	}
	raw, err = json.Marshal(result.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	var confirmed struct{ Data storage.RuleSyncReceipt }
	if err := json.Unmarshal(raw, &confirmed); err != nil || confirmed.Data.Revision != 1 {
		t.Fatalf("MCP confirmation returned an invalid receipt: %+v %v", confirmed, err)
	}
	var replayedSync storage.RuleSyncReceipt
	rest(http.MethodPost, "/rules/workspaces/sync", worker, report, &replayedSync, http.StatusOK)
	if replayedSync != confirmed.Data {
		t.Fatalf("REST did not replay the same MCP receipt: %+v", replayedSync)
	}
	var observerReceipts []storage.RuleSyncReceipt
	rest(http.MethodGet, "/projects/delivery/rule-sync-receipts", observer, nil, &observerReceipts, http.StatusOK)
	if len(observerReceipts) != 0 {
		t.Fatalf("read-only agent saw receipts from another identity: %+v", observerReceipts)
	}
	legacyBinding.Version = nil
	rest(http.MethodPost, "/rules/bind", owner, legacyBinding, nil, http.StatusOK)
	var overview []storage.RuleSyncOverview
	rest(http.MethodGet, "/projects/delivery/rule-sync-statuses", owner, nil, &overview, http.StatusOK)
	if len(overview) != 1 || overview[0].State != "out_of_date" || overview[0].Receipt != replayedSync {
		t.Fatalf("owner overview did not report drift: %+v", overview)
	}

}
