package httpapi

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

func TestNormalizeScheduledReferencesLimitDedupAndTrim(t *testing.T) {
	st := cvAStore(t)
	_ = st.PutProject(domain.Project{ID: "ref-norm", Name: "Norm"})
	_ = st.PutIssue(domain.Issue{ID: "ref-norm-issue", ProjectID: "ref-norm", Title: "需求"})
	h := &assistantHandlers{deps: &deps{repo: st}}

	tooMany := make([]domain.AssistantReference, 13)
	for i := range tooMany {
		tooMany[i] = domain.AssistantReference{Type: "issue", ID: fmt.Sprintf("x-%d", i)}
	}
	if _, err := h.normalizeScheduledReferences("ref-norm", tooMany); err == nil || !strings.Contains(err.Error(), "12") {
		t.Fatalf("13 references should be rejected by the limit, err = %v", err)
	}
	if refs, err := h.normalizeScheduledReferences("ref-norm", nil); err != nil || refs != nil {
		t.Fatalf("empty references = %+v, %v", refs, err)
	}
	if _, err := h.normalizeScheduledReferences("ref-norm", []domain.AssistantReference{{Type: "issue", ID: "  "}}); err == nil {
		t.Fatal("blank reference ID should be rejected")
	}

	refs, err := h.normalizeScheduledReferences("ref-norm", []domain.AssistantReference{
		{Type: " issue ", ID: " ref-norm-issue ", Name: "伪造", ProjectID: "other"},
		{Type: "issue", ID: "ref-norm-issue"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0] != (domain.AssistantReference{Type: "issue", ID: "ref-norm-issue"}) {
		t.Fatalf("trimmed, deduplicated identity-only references = %+v", refs)
	}
}

func TestScheduledMessageReferencesResolveOwnerProject(t *testing.T) {
	st := cvAStore(t)
	_ = st.PutProject(domain.Project{ID: "ref-home", Name: "Home"})
	_ = st.PutProject(domain.Project{ID: "ref-lib", Name: "Library"})
	_ = st.PutRepository(domain.Repository{ID: "ref-repo", ProjectID: "ref-home", Name: "app"})
	_ = st.PutAgent(domain.AgentDefinition{ID: "ref-agent", ProjectID: "ref-lib", Name: "共享 Agent", Shared: true})
	_ = st.PutSkill(domain.SkillDefinition{ID: "ref-skill", ProjectID: "ref-lib", Name: "共享技能", Shared: true})
	_ = st.PutRun(domain.Run{ID: "ref-run", Status: "succeeded", WorkflowSnapshot: domain.WorkflowDefinition{Name: "巡检"}, ExecutionContext: domain.TelemetryContext{ProjectID: "ref-home"}})
	h := &assistantHandlers{deps: &deps{repo: st}}

	got, err := h.scheduledMessageReferences("ref-home", []domain.AssistantReference{
		{Type: "repository", ID: "ref-repo"},
		{Type: "run", ID: "ref-run"},
		{Type: "agent", ID: "ref-agent"},
		{Type: "skill", ID: "ref-skill"},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []domain.AssistantReference{
		{Type: "repository", ID: "ref-repo", Name: "app", ProjectID: "ref-home", ProjectName: "Home"},
		{Type: "run", ID: "ref-run", Name: "巡检 · ref-run", ProjectID: "ref-home", ProjectName: "Home"},
		{Type: "agent", ID: "ref-agent", Name: "共享 Agent", ProjectID: "ref-lib", ProjectName: "Library"},
		{Type: "skill", ID: "ref-skill", Name: "共享技能", ProjectID: "ref-lib", ProjectName: "Library"},
	}
	if len(got) != len(want) {
		t.Fatalf("references = %+v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("reference %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	if _, err := h.scheduledMessageReferences("ref-home", []domain.AssistantReference{{Type: "repository", ID: "gone"}}); err == nil {
		t.Fatal("missing reference should fail message construction")
	}
}

func TestAssistantTaskReferenceSaveRequiresProjectAccess(t *testing.T) {
	st := cvAStore(t)
	_ = st.PutUser(domain.User{LoginName: "ref-owner"})
	_ = st.PutUser(domain.User{LoginName: "ref-outsider"})
	owner, _ := st.UserByLoginName("ref-owner")
	outsider, _ := st.UserByLoginName("ref-outsider")
	_ = st.PutProject(domain.Project{ID: "private-ref-project", Name: "Private", OwnerID: owner.ID})
	_ = st.PutIssue(domain.Issue{ID: "private-ref-issue", ProjectID: "private-ref-project", Title: "secret issue"})
	h := &assistantHandlers{deps: &deps{repo: st}}

	c, rec := cvAContext(t, http.MethodPut, "/api/assistant/tasks", `{"name":"job","prompt":"inspect","projectId":"private-ref-project","intervalSec":60,"references":[{"type":"issue","id":"private-ref-issue"}]}`, &outsider)
	h.putTask(c)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("outsider save = %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "不可用") || strings.Contains(rec.Body.String(), "不存在") {
		t.Fatalf("permission response reveals reference existence: %s", rec.Body.String())
	}
}

func TestScheduledReferencesApplyHomepageReusableAssetVisibility(t *testing.T) {
	st := cvAStore(t)
	h := &assistantHandlers{deps: &deps{repo: st}}
	for _, typ := range []string{"agent", "skill", "sop"} {
		t.Run(typ, func(t *testing.T) {
			put := func(id, project string, shared bool) {
				var err error
				switch typ {
				case "agent":
					err = st.PutAgent(domain.AgentDefinition{ID: id, Name: "Reusable", ProjectID: project, Shared: shared})
				case "skill":
					err = st.PutSkill(domain.SkillDefinition{ID: id, Name: "Reusable", ProjectID: project, Shared: shared})
				case "sop":
					err = st.PutWorkflow(domain.WorkflowDefinition{ID: id, Name: "Reusable", ProjectID: project, Shared: shared})
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			ref := []domain.AssistantReference{{Type: typ, ID: typ + "-home", ProjectID: "home", Name: "forged"}}
			put(typ+"-home", "home", false)
			if _, err := h.normalizeScheduledReferences("home", ref); err != nil {
				t.Fatalf("local private asset: %v", err)
			}
			ref[0].ID = typ + "-private"
			put(typ+"-private", "foreign", false)
			if _, err := h.normalizeScheduledReferences("home", ref); err == nil {
				t.Fatal("foreign private asset was accepted")
			}
			ref[0].ID = typ + "-shared"
			put(typ+"-shared", "foreign", true)
			if _, err := h.normalizeScheduledReferences("home", ref); err != nil {
				t.Fatalf("explicitly shared asset: %v", err)
			}
			if typ == "sop" {
				workflow, _ := st.Workflow(ref[0].ID)
				workflow.Shared = false
				if err := st.PutWorkflow(workflow); err != nil {
					t.Fatal(err)
				}
			} else {
				put(ref[0].ID, "foreign", false)
			}
			if _, err := h.normalizeScheduledReferences("home", ref); err == nil {
				t.Fatal("revoked sharing remained accessible")
			}
		})
	}
	for _, typ := range []string{"element", "unknown"} {
		if _, err := h.normalizeScheduledReferences("home", []domain.AssistantReference{{Type: typ, ID: "any"}}); err == nil || !strings.Contains(err.Error(), "无效") {
			t.Errorf("unsupported type %q: %v", typ, err)
		}
	}
}

func TestScheduledReferencesUseSelectedExecutionStorage(t *testing.T) {
	primary, selected := cvAStore(t), cvAStore(t)
	const home, foreign = "ref-selected-home", "ref-selected-foreign"
	owner := domain.User{ID: 701, LoginName: "selected-reference-owner"}
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(t, primary.PutProject(domain.Project{ID: home, Name: "primary home", OwnerID: owner.ID}))
	must(t, primary.PutProject(domain.Project{ID: foreign, Name: "primary foreign", OwnerID: owner.ID}))
	must(t, selected.PutProject(domain.Project{ID: home, Name: "selected home", OwnerID: owner.ID}))
	must(t, selected.PutProject(domain.Project{ID: foreign, Name: "selected foreign", OwnerID: 702}))
	must(t, primary.PutWorkflow(domain.WorkflowDefinition{ID: "ref-selected-workflow", ProjectID: home, Name: "primary workflow"}))
	must(t, selected.PutWorkflow(domain.WorkflowDefinition{ID: "ref-selected-workflow", ProjectID: home, Name: "selected workflow"}))

	d := &deps{repo: primary}
	ExecutionHTTPStorage{
		Projects: selected.ProjectsRepo, Issues: selected.IssuesRepo, Runs: selected.RunsRepo,
		Repositories: selected.CatalogRepo, Workflows: selected.CatalogRepo,
	}.configure(d)
	h := &assistantHandlers{deps: d}
	c, _ := cvAContext(t, http.MethodGet, "/", "", &owner)
	for _, kind := range []string{"issue", "repository", "run"} {
		t.Run(kind, func(t *testing.T) {
			put := func(store *repo.Store, id, project, label string) error {
				switch kind {
				case "issue":
					return store.PutIssue(domain.Issue{
						ID: id, ProjectID: project, Title: label, WorkflowID: "ref-selected-workflow",
					})
				case "repository":
					return store.PutRepository(domain.Repository{ID: id, ProjectID: project, Name: label})
				default:
					return store.PutRun(domain.Run{
						ID: id, Status: "succeeded", ExecutionContext: domain.TelemetryContext{ProjectID: project},
						WorkflowSnapshot: domain.WorkflowDefinition{Name: label},
						Nodes:            map[string]*domain.NodeRun{"result": {Status: "succeeded", Output: label}},
					})
				}
			}
			id := "selected-" + kind
			must(t, put(primary, id, foreign, "primary "+kind))
			must(t, put(selected, id, home, "selected "+kind))
			ref := domain.AssistantReference{Type: kind, ID: id, Name: "untrusted-name", ProjectID: foreign, ProjectName: "untrusted-project"}
			normalized, err := h.normalizeScheduledReferences(home, []domain.AssistantReference{ref, ref})
			if err != nil || !slices.Equal(normalized, []domain.AssistantReference{{Type: kind, ID: id}}) {
				t.Fatalf("persisted references = %+v, %v", normalized, err)
			}
			label := "selected " + kind
			if kind == "run" {
				label += " · " + id
			}
			want := domain.AssistantReference{Type: kind, ID: id, Name: label, ProjectID: home, ProjectName: "selected home"}
			expanded, err := h.scheduledMessageReferences(home, normalized)
			if err != nil || !slices.Equal(expanded, []domain.AssistantReference{want}) {
				t.Fatalf("scheduled message references = %+v, %v; want %+v", expanded, err, want)
			}
			resolved, data, err := h.accessibleWorkbenchReference(c, owner.ID, want, home)
			if err != nil || resolved != want || !strings.Contains(data, "selected "+kind) || strings.Contains(data, "primary") {
				t.Fatalf("resolved workbench reference = %+v, %s, %v", resolved, data, err)
			}
			if kind == "issue" && !strings.Contains(data, "\"workflowName\":\"selected workflow\"") {
				t.Fatalf("issue lost its selected linked workflow: %s", data)
			}

			req := &assistantRequest{ProjectID: home, Messages: []assistantMessage{{Role: "user", Content: "Inspect", References: expanded}}}
			if err := h.prepareWorkbenchContext(c, req, owner); err != nil || !strings.Contains(req.contextText, "selected "+kind) ||
				strings.Contains(req.contextText, "primary") {
				t.Fatalf("prompt context did not use the selected reference: %q, %v", req.contextText, err)
			}

			for _, scenario := range []struct {
				name            string
				selectedProject string
			}{
				{name: "missing-from-selected"},
				{name: "transferred-out-of-project", selectedProject: foreign},
			} {
				t.Run(scenario.name, func(t *testing.T) {
					id := kind + "-" + scenario.name
					must(t, put(primary, id, home, "primary only or stale"))
					if scenario.selectedProject != "" {
						must(t, put(selected, id, scenario.selectedProject, "current private record"))
					}
					// Assert validation and invocation both recheck authoritative scope.
					stored := domain.AssistantReference{Type: kind, ID: id}
					if _, err := h.normalizeScheduledReferences(home, []domain.AssistantReference{stored}); err == nil {
						t.Fatal("accepted an out-of-scope reference for scheduling")
					}
					if _, err := h.scheduledMessageReferences(home, []domain.AssistantReference{stored}); err == nil {
						t.Fatal("executed a saved reference after scope was lost")
					}
					if _, data, err := h.accessibleWorkbenchReference(c, owner.ID, stored, ""); err == nil || data != "" {
						t.Fatalf("personal conversation read a missing or inaccessible selected reference: %q, %v", data, err)
					}
				})
			}
		})
	}

	must(t, primary.PutAgent(domain.AgentDefinition{ID: "ref-legacy-shared", ProjectID: foreign, Name: "Shared Agent", Shared: true}))
	shared := domain.AssistantReference{Type: "agent", ID: "ref-legacy-shared", Name: "Shared Agent", ProjectID: foreign, ProjectName: "selected foreign"}
	expanded, err := h.scheduledMessageReferences(home, []domain.AssistantReference{{Type: shared.Type, ID: shared.ID}})
	if err != nil || !slices.Equal(expanded, []domain.AssistantReference{shared}) {
		t.Fatalf("legacy shared reference lost its owner or visibility: %+v, %v", expanded, err)
	}
}
