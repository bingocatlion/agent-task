package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
)

func TestWorkbenchReferencesAndAssetsUseSelectedExecutionStorage(t *testing.T) {
	testWorkbenchSelectedExecutionStorage(t, cvAStore(t), cvAStore(t))
}

func TestWorkbenchReferencesAndAssetsUseSelectedMySQL(t *testing.T) {
	dsn := os.Getenv("AGENTFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("isolated loopback MySQL fixture required")
	}
	if !loopbackMySQLDSN(dsn) {
		t.Fatal("Workbench acceptance requires a loopback MySQL fixture")
	}
	selected, err := repo.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testWorkbenchSelectedExecutionStorage(t, cvAStore(t), selected)
}

func testWorkbenchSelectedExecutionStorage(t *testing.T, primary, selected *repo.Store) {
	t.Helper()
	const home, other = "workbench-selected", "workbench-foreign"
	owner := domain.User{ID: 501, LoginName: "selected-workbench-owner"}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(primary.PutProject(domain.Project{ID: other, Name: "Primary accessible", OwnerID: owner.ID}))
	must(primary.PutProject(domain.Project{ID: home, Name: "Primary home", OwnerID: owner.ID + 1}))
	must(selected.PutProject(domain.Project{ID: other, Name: "Selected private", OwnerID: owner.ID + 1}))
	must(selected.PutProject(domain.Project{ID: home, Name: "Selected home", OwnerID: owner.ID}))
	seed := func(store *repo.Store, project, key, label string) {
		t.Helper()
		workflow := domain.WorkflowDefinition{ID: key + "-sop", ProjectID: project, Name: label + " LOOP",
			Nodes: []domain.WorkflowNode{{ID: "agent", Type: "agent", AgentID: key + "-agent"}}}
		must(store.PutWorkflow(workflow))
		must(store.PutMCPServer(domain.MCPServerDefinition{ID: key + "-mcp", ProjectID: project, Scope: "project", Name: label + " MCP",
			Transport: "http", URL: "https://" + strings.ReplaceAll(strings.ToLower(label), " ", "-") + ".invalid/mcp"}))
		must(store.PutAgent(domain.AgentDefinition{ID: key + "-agent", ProjectID: project, Name: label + " role", Prompt: label + " role body",
			Skills: []string{key + "-skill"}, MCPServers: []string{key + "-mcp"}}))
		must(store.PutSkillSnapshot(domain.SkillDefinition{ID: key + "-skill", ProjectID: project, Name: label + " skill"},
			[]assetstore.FileInput{{Path: "SKILL.md", Content: []byte(label + " skill body")}}, true))
		must(store.PutRepository(domain.Repository{ID: key + "-repository", ProjectID: project, Name: label + " repository"}))
		must(store.PutIssue(domain.Issue{ID: key + "-issue", ProjectID: project, Title: label + " issue", WorkflowID: workflow.ID}))
		must(store.PutRun(domain.Run{ID: key + "-run", WorkflowID: workflow.ID, WorkflowSnapshot: workflow, Status: "succeeded",
			ExecutionContext: domain.TelemetryContext{ProjectID: project, IssueID: key + "-issue"},
			Repository:       domain.RepositoryContext{RepositoryID: key + "-repository"},
			Nodes:            map[string]*domain.NodeRun{"agent": {Status: "succeeded"}}}))
	}
	seed(primary, other, "chosen", "Primary shadow")
	seed(primary, home, "removed", "Removed legacy")
	seed(primary, home, "moved", "Moved legacy")
	seed(selected, home, "chosen", "Selected current")
	seed(selected, other, "moved", "Selected foreign")

	d := &deps{repo: primary}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Issues: selected.IssuesRepo, Runs: selected.RunsRepo,
		Repositories: selected.CatalogRepo, Workflows: selected.CatalogRepo, Assets: selected.CatalogRepo}.configure(d)
	h := &assistantHandlers{deps: d}
	checkRefs := func(query string, global bool) []domain.AssistantReference {
		t.Helper()
		c, rec := workbenchContext(owner, http.MethodGet, "/api/assistant/references?"+query, bytes.NewBuffer(nil))
		h.workbenchReferences(c)
		if rec.Code != http.StatusOK {
			t.Fatalf("references %s returned %d: %s", query, rec.Code, rec.Body.String())
		}
		var refs []domain.AssistantReference
		if global {
			var page struct{ Items []domain.AssistantReference }
			must(json.Unmarshal(rec.Body.Bytes(), &page))
			refs = page.Items
		} else {
			must(json.Unmarshal(rec.Body.Bytes(), &refs))
		}
		if global && !strings.Contains(query, "&q=") {
			var projectRefs []domain.AssistantReference
			for _, ref := range refs {
				if strings.HasPrefix(ref.ID, "removed-") || strings.HasPrefix(ref.ID, "moved-") {
					t.Fatalf("global picker exposed stale or foreign object: %+v", ref)
				}
				if ref.ProjectID == home {
					projectRefs = append(projectRefs, ref)
				}
			}
			refs = projectRefs
		}
		if len(refs) != 6 {
			t.Fatalf("references %s = %+v, want all six current objects", query, refs)
		}
		for _, ref := range refs {
			if ref.ID != "chosen-"+ref.Type || !strings.HasPrefix(ref.Name, "Selected current ") || ref.ProjectID != home || ref.ProjectName != "Selected home" {
				t.Fatalf("reference resolved outside the selected project: %+v", ref)
			}
		}
		return refs
	}
	refs := checkRefs("projectId="+home+"&runId=chosen-run", false)
	checkRefs("scope=all&q=Selected+home", true)
	checkRefs("scope=all", true)
	for _, id := range []string{"removed-run", "moved-run"} {
		c, rec := workbenchContext(owner, http.MethodGet, "/api/assistant/references?projectId="+home+"&runId="+id, bytes.NewBuffer(nil))
		h.workbenchReferences(c)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("unauthorized task filter %s returned %d: %s", id, rec.Code, rec.Body.String())
		}
	}
	for _, ref := range refs {
		c, _ := workbenchContext(owner, http.MethodPost, "/api/assistant/chat", bytes.NewBuffer(nil))
		for _, prefix := range []string{"removed-", "moved-"} {
			_, data, err := h.accessibleWorkbenchReference(c, owner.ID, domain.AssistantReference{Type: ref.Type, ID: prefix + ref.Type}, "")
			if err == nil || data != "" {
				t.Fatalf("unavailable %s reference expanded to %q: %v", ref.Type, data, err)
			}
		}
	}
	c, _ := workbenchContext(owner, http.MethodPost, "/api/assistant/chat", bytes.NewBuffer(nil))
	req := assistantRequest{ProjectID: home, RunID: "chosen-run", Messages: []assistantMessage{
		{Role: "user", Content: "Review the run", References: refs},
	}}
	must(h.prepareWorkbenchContext(c, &req, owner))
	if len(req.roles) != 1 || req.roles[0].Role.Prompt != "Selected current role body" || len(req.skills) != 1 || req.skills[0].ID != "chosen-skill" ||
		!strings.Contains(req.contextText, "Selected current LOOP") || strings.Contains(req.contextText, "Primary shadow") {
		t.Fatalf("Workbench turn used a different catalog: roles=%+v skills=%+v", req.roles, req.skills)
	}
	if mcp, ok := h.lookupAssistantMCP(home, owner.ID, "chosen-mcp"); !ok || mcp.URL != "https://selected-current.invalid/mcp" {
		t.Fatalf("wrong selected role MCP: %+v", mcp)
	}
	for _, id := range []string{"removed-mcp", "moved-mcp"} {
		if _, ok := h.lookupAssistantMCP(home, owner.ID, id); ok {
			t.Fatalf("unavailable MCP appeared in the current project: %s", id)
		}
	}
	var chosenMCP bool
	for _, mcp := range h.assistantHTTPMCPs(home, owner.ID) {
		if mcp.ID == "chosen-mcp" && mcp.URL == "https://selected-current.invalid/mcp" {
			chosenMCP = true
		}
	}
	if !chosenMCP {
		t.Fatal("HTTP tool session did not select the current role MCP")
	}
	designer := assistantRequest{ProjectID: home, ReferenceWorkflowIDs: []string{"chosen-sop", "removed-sop", "moved-sop"}}
	must(h.prepareSOPDesignerContext(c, &designer, owner))
	if !strings.Contains(designer.contextText, "Selected current LOOP") || !strings.Contains(designer.contextText, "Selected current role") ||
		strings.Contains(designer.contextText, "Primary shadow") || strings.Contains(designer.contextText, "Selected foreign") {
		t.Fatal("LOOP designer used a different project catalog")
	}
	root := t.TempDir()
	must(h.writeConversationAssets(root, req, nil))
	for name, suffix := range map[string]string{
		"skills/chosen-skill/SKILL.md": "skill body",
		"agents/role-chosen-agent.md":  "role body",
	} {
		body, err := os.ReadFile(filepath.Join(root, "home", ".codebuddy", name))
		if err != nil || !bytes.Contains(body, []byte("Selected current "+suffix)) || bytes.Contains(body, []byte("Primary shadow")) {
			t.Fatalf("wrong mounted snapshot for %s: %q %v", name, body, err)
		}
	}
}

type workbenchRunDetailsWithoutSummaries struct{ runstore.HTTPStore }

func TestWorkbenchRunReferencesRequireSelectedSummaries(t *testing.T) {
	h, owner := workbenchFixture(t)
	h.runHTTP = workbenchRunDetailsWithoutSummaries{h.repo.RunsRepo}
	for _, tc := range []struct {
		kind   string
		status int
	}{{"run", http.StatusServiceUnavailable}, {"agent", http.StatusOK}} {
		c, rec := workbenchContext(owner, http.MethodGet, "/api/assistant/references?projectId=workbench&type="+tc.kind, bytes.NewBuffer(nil))
		h.workbenchReferences(c)
		if rec.Code != tc.status {
			t.Fatalf("type=%s got %d: %s", tc.kind, rec.Code, rec.Body.String())
		}
	}
}

func TestSortAssistantReferencesOrdersByNameTypeID(t *testing.T) {
	refs := []domain.AssistantReference{
		{Type: "skill", ID: "b", Name: "deploy"},
		{Type: "agent", ID: "z", Name: "deploy"},
		{Type: "skill", ID: "a", Name: "deploy"},
		{Type: "agent", ID: "x", Name: "build"},
	}
	sortAssistantReferences(refs)
	got := []string{}
	for _, ref := range refs {
		got = append(got, ref.Name+"/"+ref.Type+"/"+ref.ID)
	}
	want := []string{"build/agent/x", "deploy/agent/z", "deploy/skill/a", "deploy/skill/b"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

func TestPageAssistantReferencesClampsOffsetAndReportsNext(t *testing.T) {
	refs := make([]domain.AssistantReference, 5)
	for i := range refs {
		refs[i].ID = string(rune('a' + i))
	}
	cases := []struct {
		offset, size int
		ids          string
		next         int
	}{
		{offset: 0, size: 2, ids: "ab", next: 2},
		{offset: 2, size: 2, ids: "cd", next: 4},
		{offset: 4, size: 2, ids: "e", next: 0},
		{offset: -3, size: 2, ids: "ab", next: 2},
		{offset: 9, size: 2, ids: "", next: 0},
		{offset: 0, size: 5, ids: "abcde", next: 0},
	}
	for _, tc := range cases {
		page, next := pageAssistantReferences(refs, tc.offset, tc.size)
		ids := ""
		for _, ref := range page {
			ids += ref.ID
		}
		if page == nil || ids != tc.ids || next != tc.next {
			t.Fatalf("offset=%d size=%d: ids=%q next=%d nil=%v, want ids=%q next=%d", tc.offset, tc.size, ids, next, page == nil, tc.ids, tc.next)
		}
	}
}

// The global picker must return sorted pages of workbenchReferencePageSize
// items and hand out the next offset until the last page.
func TestWorkbenchReferencesGlobalScopeReturnsSortedPages(t *testing.T) {
	h, u := workbenchFixture(t)
	const total = workbenchReferencePageSize + 5
	// Agents and skills interleave by name, so the merged list is only in
	// order if the handler sorts it after collecting every type.
	for i := total - 1; i >= 0; i-- {
		name := fmt.Sprintf("pagecase-%02d", i)
		var err error
		if i%2 == 0 {
			err = h.repo.PutAgent(domain.AgentDefinition{ID: name, ProjectID: "workbench", Name: name})
		} else {
			err = h.repo.PutSkill(domain.SkillDefinition{ID: name, ProjectID: "workbench", Name: name})
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	page := func(offset int) ([]domain.AssistantReference, int) {
		t.Helper()
		c, rec := workbenchContext(u, "GET", fmt.Sprintf("/api/assistant/references?scope=all&q=pagecase&offset=%d", offset), bytes.NewBuffer(nil))
		h.workbenchReferences(c)
		var result struct {
			Items      []domain.AssistantReference `json:"items"`
			NextOffset int                         `json:"nextOffset"`
		}
		if rec.Code != 200 {
			t.Fatalf("offset=%d status=%d %s", offset, rec.Code, rec.Body.String())
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result.Items, result.NextOffset
	}
	ids := func(refs []domain.AssistantReference) []string {
		out := []string{}
		for _, ref := range refs {
			out = append(out, ref.ID)
		}
		return out
	}
	want := func(from, to int) []string {
		out := []string{}
		for i := from; i < to; i++ {
			out = append(out, fmt.Sprintf("pagecase-%02d", i))
		}
		return out
	}
	items, next := page(0)
	if got := ids(items); !reflect.DeepEqual(got, want(0, workbenchReferencePageSize)) || next != workbenchReferencePageSize {
		t.Fatalf("first page = %v next=%d", got, next)
	}
	items, next = page(next)
	if got := ids(items); !reflect.DeepEqual(got, want(workbenchReferencePageSize, total)) || next != 0 {
		t.Fatalf("last page = %v next=%d", got, next)
	}
}
