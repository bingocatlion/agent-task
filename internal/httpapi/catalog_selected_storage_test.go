// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/issuestore"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestCatalogApprovalUsesSelectedExecutionStores(t *testing.T) {
	testCatalogApprovalSelectedStores(t, cvAStore(t))
}

func TestCatalogApprovalUsesSelectedMySQL(t *testing.T) {
	dsn := os.Getenv("AGENTFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("isolated loopback MySQL fixture required")
	}
	if !loopbackMySQLDSN(dsn) {
		t.Fatal("catalog acceptance requires a loopback MySQL fixture")
	}
	selected, err := repo.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testCatalogApprovalSelectedStores(t, selected)
	testCatalogSandboxDeleteProtectsSelectedRevision(t, selected)
}

func TestCatalogApprovalUsesSelectedPostgres(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_CATALOG_DSN")
	if dsn == "" {
		t.Skip("isolated loopback PostgreSQL fixture required")
	}
	target, err := url.Parse(dsn)
	if err != nil || target.Hostname() != "127.0.0.1" || !strings.HasPrefix(target.Path, "/mantis_test_") || target.Query().Get("sslmode") != "verify-full" {
		t.Fatal("catalog acceptance requires a loopback PostgreSQL fixture with verified TLS")
	}
	selected, err := repo.OpenPostgresExecution(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testCatalogApprovalSelectedStores(t, selected)
	testCatalogSandboxDeleteProtectsSelectedRevision(t, selected)
}

func testCatalogApprovalSelectedStores(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "selected-catalog-approval-fixture")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	primary := cvAStore(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	const (
		projectID = "approval-selected-catalog"
		roleID    = "approval-selected-role"
		oldRole   = "approval-primary-role"
		workflow  = "approval-selected-workflow"
		otherFlow = "approval-selected-unused"
		mcpID     = "approval-selected-mcp"
	)
	owner := domain.User{ID: 8327, StaffID: 8327, LoginName: "selected-catalog-owner"}
	viewer := domain.User{ID: 8328, StaffID: 8328, LoginName: "selected-catalog-viewer"}
	must(selected.PutUser(owner))
	must(selected.PutUser(viewer))
	must(selected.PutProject(domain.Project{ID: projectID, Name: "Selected project", OwnerID: owner.ID,
		Members: []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}))
	must(primary.PutAgent(domain.AgentDefinition{ID: oldRole, Name: "Primary role", ProjectID: projectID}))
	must(primary.PutWorkflow(domain.WorkflowDefinition{ID: otherFlow, Name: "Primary workflow", ProjectID: projectID}))
	shadowRun := domain.Run{ID: "approval-shadow-run", WorkflowID: otherFlow, Status: "running"}
	must(primary.PutRun(shadowRun))
	must(primary.PutIssue(domain.Issue{ID: "approval-shadow-issue", ProjectID: projectID, Title: "Shadow", Status: "todo", WorkflowID: otherFlow}))

	stores := ExecutionHTTPStorage{
		Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo, Assets: selected.CatalogRepo,
		Workflows: selected.CatalogRepo, Issues: selected.IssuesRepo, Runs: selected.RunsRepo,
	}
	execution := engine.New(primary, runtime.NewManager(t.TempDir()))
	router, background := NewWithNotificationsAndBackground(t.Context(), primary, execution, nil, "", "",
		notification.New(primary), BackgroundOptions{ExecutionStorage: stores})
	t.Cleanup(background.Stop)
	d := &deps{repo: primary}
	stores.configure(d)
	assistant := &assistantHandlers{deps: d}
	warnings := func(tool, id string) string {
		return strings.Join(assistant.assistantDraftWarnings(projectID, assistantDraft{Tool: tool, Path: map[string]any{"id": id}}), "|")
	}
	deleteWorkflow := func(user domain.User, id string, status int, message string) {
		t.Helper()
		path := "/api/workflows/" + id
		if status == http.StatusNoContent {
			rec := doJSONAsUser(t, router, user, http.MethodDelete, path, "")
			if rec.Code != status {
				t.Fatalf("delete %s returned %d: %s", id, rec.Code, rec.Body.String())
			}
			return
		}
		out := requestJSONAuthed[map[string]string](t, router, user, http.MethodDelete, path, nil, status)
		if !strings.Contains(out["error"], message) {
			t.Fatalf("delete %s returned %q, want %q", id, out["error"], message)
		}
	}

	role := domain.AgentDefinition{ID: roleID, Name: "Selected role", ProjectID: projectID}
	requestJSONAuthed[domain.AgentDefinition](t, router, owner, http.MethodPut, "/api/agents", role, http.StatusOK)
	mcp := domain.MCPServerDefinition{ID: mcpID, Name: "Selected MCP", Scope: "project", ProjectID: projectID, Transport: "http", URL: "https://example.invalid/mcp"}
	requestJSONAuthed[domain.MCPServerDefinition](t, router, owner, http.MethodPut, "/api/mcp-servers", mcp, http.StatusOK)
	if _, ok := primary.Agent(roleID); ok {
		t.Fatal("agent write leaked into the primary catalog")
	}
	if _, ok := primary.MCPServer(mcpID); ok {
		t.Fatal("MCP write leaked into the primary catalog")
	}
	if saved, ok := selected.MCPServer(mcpID); !ok || saved.ProjectID != projectID {
		t.Fatalf("selected MCP write missing: %+v", saved)
	}
	servers := selected.MCPServers()
	for _, alias := range defaultProjectMarketMCPAliases {
		if !slices.ContainsFunc(servers, func(server domain.MCPServerDefinition) bool {
			return server.ProjectID == projectID && sameMarketItem(server.MarketID, alias)
		}) {
			t.Fatalf("default MCP %s was not seeded in the selected catalog", alias)
		}
	}

	draftWarnings := func(w domain.WorkflowDefinition) string {
		t.Helper()
		body, err := json.Marshal(w)
		must(err)
		return strings.Join(assistant.assistantDraftWarnings(projectID, assistantDraft{Tool: "workflows_save", Body: body}), "|")
	}
	wf := domain.WorkflowDefinition{ID: workflow, Name: "Selected review workflow", ProjectID: projectID, Shared: true, AutoSelectSandbox: true,
		Nodes: []domain.WorkflowNode{{ID: "review", Name: "Review", Type: "agent", AgentID: roleID}}}
	if warning := draftWarnings(wf); warning != "" {
		t.Fatalf("valid selected role blocked by preflight: %s", warning)
	}
	invalid := wf
	invalid.Nodes = []domain.WorkflowNode{{ID: "review", Name: "Review", Type: "agent", AgentID: oldRole}}
	if warning := draftWarnings(invalid); !strings.Contains(warning, oldRole) {
		t.Fatalf("primary-only role passed preflight: %q", warning)
	}
	requestJSONAuthed[map[string]string](t, router, owner, http.MethodPut, "/api/workflows", invalid, http.StatusBadRequest)
	saved := requestJSONAuthed[domain.WorkflowDefinition](t, router, owner, http.MethodPut, "/api/workflows", wf, http.StatusOK)
	if saved.ID != workflow {
		t.Fatalf("workflow save returned %+v", saved)
	}
	if warning := warnings("agents_delete", roleID); !strings.Contains(warning, wf.Name) {
		t.Fatalf("role preflight missed selected workflow: %q", warning)
	}
	requestJSONAuthed[map[string]string](t, router, owner, http.MethodDelete, "/api/agents/"+roleID, nil, http.StatusConflict)

	unused := domain.WorkflowDefinition{ID: otherFlow, Name: "Selected unused workflow", ProjectID: projectID}
	must(selected.PutWorkflow(unused))
	run := domain.Run{ID: "approval-selected-run", WorkflowID: workflow, Status: "waiting"}
	must(selected.PutRun(run))
	deleteWorkflow(viewer, workflow, http.StatusForbidden, "")
	if warning := warnings("workflows_delete", workflow); !strings.Contains(warning, "1 个进行中的运行") {
		t.Fatalf("preflight missed selected run: %q", warning)
	}
	deleteWorkflow(owner, workflow, http.StatusConflict, "进行中的运行")
	run.Status = "succeeded"
	must(selected.PutRun(run))

	issue := domain.Issue{ID: "approval-selected-issue", ProjectID: projectID, Title: "Selected requirement", Status: "todo",
		WorkflowID: "approval-first-step", SOPBindings: []domain.IssueSOPBinding{{WorkflowID: "approval-first-step"}, {WorkflowID: workflow}}}
	must(selected.PutIssue(issue))
	foreign := domain.Issue{ID: "approval-private-requirement", ProjectID: "approval-other-team", Title: "Private requirement",
		Status: "todo", WorkflowID: workflow}
	must(selected.PutProject(domain.Project{ID: foreign.ProjectID, Name: "Other team", OwnerID: viewer.ID}))
	must(selected.PutIssue(foreign))
	if warning := warnings("workflows_delete", workflow); !strings.Contains(warning, issue.ID) || strings.Contains(warning, foreign.ID) {
		t.Fatalf("preflight did not isolate issue binding details: %q", warning)
	}
	deletePath := "/api/workflows/" + workflow
	checkScopedBlock := func(visible, hidden string) {
		t.Helper()
		out := requestJSONAuthed[map[string]string](t, router, owner, http.MethodDelete, deletePath, nil, http.StatusConflict)
		if !strings.Contains(out["error"], visible) || strings.Contains(out["error"], hidden) {
			t.Fatalf("deletion conflict did not isolate issue binding details: %q", out["error"])
		}
	}
	checkScopedBlock(issue.ID, foreign.ID)
	draft := assistantDraft{Tool: "workflows_delete", Path: map[string]any{"id": workflow}}
	reply := assistant.resolveAssistantDrafts(t.Context(), viewer, foreign.ProjectID, []assistantDraft{draft}, AssistantApprovalConfirm)
	warning := strings.Join(reply[0].Warnings, "|")
	if !strings.Contains(warning, "当前项目中不存在") || strings.Contains(warning, issue.ID) || strings.Contains(warning, foreign.ID) {
		t.Fatalf("assistant preflight crossed the conversation project: %q", warning)
	}
	issue.Status = "closed"
	must(selected.PutIssue(issue))
	checkScopedBlock("未关闭的 Issue", foreign.ID)
	if warning := warnings("workflows_delete", workflow); !strings.Contains(warning, "未关闭的 Issue") || strings.Contains(warning, foreign.ID) {
		t.Fatalf("private external binding was exposed or did not block the preflight: %q", warning)
	}
	foreign.Status = "closed"
	must(selected.PutIssue(foreign))
	if warning := warnings("workflows_delete", workflow); warning != "" {
		t.Fatalf("closed issue or finished run blocked deletion: %q", warning)
	}

	storesWithoutReferences := stores
	storesWithoutReferences.Issues = struct{ issuestore.ContentStore }{selected.IssuesRepo}
	storesWithoutReferences.configure(d)
	if warning := warnings("workflows_delete", workflow); !strings.Contains(warning, "无法检查") {
		t.Fatalf("unavailable reference reader appeared clear: %q", warning)
	}
	stores.configure(d)
	if warning := warnings("workflows_delete", otherFlow); warning != "" {
		t.Fatalf("primary references blocked selected deletion: %q", warning)
	}
	deleteWorkflow(owner, otherFlow, http.StatusNoContent, "")
	if _, ok := selected.Workflow(otherFlow); ok {
		t.Fatal("unreferenced selected workflow was not deleted")
	}
	if _, ok := primary.Workflow(otherFlow); !ok {
		t.Fatal("deletion touched the matching primary workflow")
	}

	saved.Name = "Concurrent edit"
	updated, err := selected.SaveWorkflow(saved)
	must(err)
	err = selected.DeleteWorkflowForSnapshot(t.Context(), saved)
	if conflict, ok := apperr.As(err); !ok || conflict.Kind != apperr.Conflict {
		t.Fatalf("stale deletion returned %v", err)
	}
	if live, ok := selected.Workflow(workflow); !ok || live.Revision != updated.Revision {
		t.Fatal("stale deletion changed the current workflow")
	}
	deleteWorkflow(owner, workflow, http.StatusNoContent, "")
}
