package httpapi

import (
	"net/http"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

type evoFindingRunsResponse struct {
	Items    []evoFindingRun `json:"items"`
	Complete bool            `json:"complete"`
	Total    int             `json:"total"`
}

func TestEvolutionFindingRuns(t *testing.T) {
	env := newEvoTestEnv(t)
	for _, id := range []string{"one", "two"} {
		env.seedRun(t, id, "failed", "failed", "compile failed line 12")
	}
	env.seedRun(t, "three", "failed", "failed", "network unavailable")
	diag := requestJSON[struct {
		Findings []domain.EvoFinding `json:"findings"`
	}](t, env.router, http.MethodPost, "/api/evolution/diagnose", map[string]any{"projectId": "evo-p"}, http.StatusOK)
	if len(diag.Findings) != 1 || len(diag.Findings[0].Clusters) != 2 {
		t.Fatalf("diagnosis: %+v", diag)
	}
	f := diag.Findings[0]
	cluster := f.Clusters[0]
	url := "/api/evolution/findings/" + f.ID + "/runs?cluster=" + cluster.ID
	res := requestJSON[evoFindingRunsResponse](t, env.router, http.MethodGet, url, nil, http.StatusOK)
	if !res.Complete || res.Total != 2 || len(res.Items) != 2 {
		t.Fatalf("records: %+v", res)
	}
	for _, item := range res.Items {
		if item.RunID == "three" || item.Detail != "compile failed line 12" || item.WorkflowName != env.wf.Name || item.Unavailable {
			t.Fatalf("wrong cluster or missing details: %+v", item)
		}
	}
	requestJSON[map[string]any](t, env.router, http.MethodGet, "/api/evolution/findings/"+f.ID+"/runs?cluster=forged", nil, http.StatusNotFound)

	foreign := domain.Run{ID: "foreign", WorkflowID: "other-workflow", Status: "failed", ExecutionContext: domain.TelemetryContext{ProjectID: "other-project"}, WorkflowSnapshot: domain.WorkflowDefinition{ID: "other-workflow", ProjectID: "other-project"}, Input: "private"}
	if err := env.store.PutRun(foreign); err != nil {
		t.Fatal(err)
	}
	f.Clusters[0].Occurrences = append(f.Clusters[0].Occurrences, domain.EvoClusterOccurrence{RunID: "foreign", Detail: "private"}, domain.EvoClusterOccurrence{RunID: "deleted", Detail: "private"})
	f.Clusters[0].Runs = 4
	if err := env.store.PutEvoFinding(f); err != nil {
		t.Fatal(err)
	}
	res = requestJSON[evoFindingRunsResponse](t, env.router, http.MethodGet, url, nil, http.StatusOK)
	if len(res.Items) != 4 {
		t.Fatalf("missing unavailable placeholders: %+v", res)
	}
	for _, item := range res.Items {
		if item.RunID == "foreign" || item.RunID == "deleted" {
			if !item.Unavailable || item.Detail != "" || item.IssueTitle != "" {
				t.Fatalf("leaked unavailable record: %+v", item)
			}
		}
	}

	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	requestJSON[map[string]any](t, env.router, http.MethodGet, url, nil, http.StatusUnauthorized)
	p, _ := env.store.Project("evo-p")
	p.OwnerID = env.user.ID + 10000
	if err := env.store.PutProject(p); err != nil {
		t.Fatal(err)
	}
	requestJSONAuthed[map[string]any](t, env.router, env.user, http.MethodGet, url, nil, http.StatusForbidden)
	p, _ = env.store.Project("evo-p")
	p.OwnerID = env.user.ID
	if err := env.store.PutProject(p); err != nil {
		t.Fatal(err)
	}
	requestJSONAuthed[evoFindingRunsResponse](t, env.router, env.user, http.MethodGet, url, nil, http.StatusOK)
}

func TestEvolutionFindingRunsLegacy(t *testing.T) {
	env := newEvoTestEnv(t)
	env.seedRun(t, "old", "failed", "failed", "old failure")
	f := domain.EvoFinding{ID: "legacy", ProjectID: "evo-p", AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID, Status: domain.EvoFindingOpen, Clusters: []domain.EvoSignalCluster{{Kind: "node_failed", Label: "old failure", Runs: 5, RunID: "old"}}}
	if err := env.store.PutEvoFinding(f); err != nil {
		t.Fatal(err)
	}
	res := requestJSON[evoFindingRunsResponse](t, env.router, http.MethodGet, "/api/evolution/findings/legacy/runs?cluster=legacy-0", nil, http.StatusOK)
	if res.Complete || res.Total != 5 || len(res.Items) != 1 {
		t.Fatalf("legacy must not claim completeness: %+v", res)
	}
}

func TestEvolutionFindingRunsUsesSelectedStorage(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	env := newEvoTestEnv(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const projectID = "evo-p"
	const issueID = "shared-issue-id"
	project := domain.Project{ID: projectID, Name: "Evolution", OwnerID: env.user.ID}
	must(env.store.PutProject(project))
	must(selected.PutProject(project))
	must(env.store.PutIssue(domain.Issue{ID: issueID, ProjectID: projectID, Title: "Primary issue"}))
	must(selected.PutIssue(domain.Issue{ID: issueID, ProjectID: projectID, Title: "Selected issue"}))
	primary := env.seedRun(t, "finding-shared-run-id", "failed", "failed", "primary-only details")
	primary.ExecutionContext.IssueID = issueID
	must(env.store.PutRun(primary))
	current := primary
	current.Status = "succeeded"
	current.WorkflowSnapshot.Name = "Selected workflow snapshot"
	current.Nodes = map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "succeeded", ReworkCount: 1}}
	current.ExecutionContext.ProjectID = ""
	must(selected.PutRun(current))

	moved := env.seedRun(t, "finding-moved-run-id", "failed", "failed", "private moved evidence")
	moved.ExecutionContext.ProjectID = "different-project"
	must(selected.PutRun(moved))
	primaryOnly := env.seedRun(t, "finding-primary-only-run-id", "failed", "failed", "private primary evidence")
	finding := domain.EvoFinding{ID: "selected-finding", ProjectID: projectID,
		AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID, Status: domain.EvoFindingOpen,
		Clusters: []domain.EvoSignalCluster{{ID: "build", NodeID: "code", Runs: 3, Occurrences: []domain.EvoClusterOccurrence{
			{RunID: current.ID, Detail: "Build output required rework"},
			{RunID: moved.ID, Detail: "private moved evidence"},
			{RunID: primaryOnly.ID, Detail: "private primary evidence"},
		}}},
	}
	must(env.store.PutEvoFinding(finding))
	d := &deps{repo: env.store}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Issues: selected.IssuesRepo}.configure(d)
	router := gin.New()
	registerEvolutionRoutes(router, newEvolutionHandlers(d))
	const path = "/api/evolution/findings/selected-finding/runs?cluster=build"
	res := requestJSONAuthed[evoFindingRunsResponse](t, router, env.user, http.MethodGet, path, nil, http.StatusOK)
	if !res.Complete || len(res.Items) != 3 {
		t.Fatalf("missing finding occurrences: %+v", res)
	}
	for _, item := range res.Items {
		if item.RunID == current.ID {
			if item.Unavailable || item.WorkflowName != current.WorkflowSnapshot.Name || item.IssueTitle != "Selected issue" || item.Status != "reworked" {
				t.Fatalf("finding did not read the selected run and issue: %+v", item)
			}
		} else if !item.Unavailable || item.Detail != "" || item.IssueTitle != "" {
			t.Fatalf("finding exposed unavailable run evidence: %+v", item)
		}
	}
	must(selected.DB.Exec("ALTER TABLE runs RENAME TO temporarily_unavailable_runs").Error)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, path, nil, http.StatusServiceUnavailable)
}

func TestSelectedEvolutionFindingMutationsRequireBothStoreAuthorities(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	env := newEvoTestEnv(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	user := env.user
	const projectID = "evo-p"
	must(selected.PutUser(domain.User{ID: user.ID, StaffID: user.StaffID, LoginName: user.LoginName}))
	project := domain.Project{ID: projectID, Name: "Evolution", OwnerID: user.ID}
	must(env.store.PutProject(project))
	must(selected.PutProject(project))
	finding := domain.EvoFinding{ID: "selected-write-finding", ProjectID: projectID, AssetKind: domain.EvoAssetAgent,
		AssetID: env.agent.ID, Status: domain.EvoFindingOpen, SelectedSOPDetection: true}
	must(env.store.PutEvoFinding(finding))

	routes := func(stores ExecutionHTTPStorage) *gin.Engine {
		d := &deps{repo: env.store, fixedExecution: true}
		stores.configure(d)
		g := gin.New()
		registerEvolutionRoutes(g, newEvolutionHandlers(d))
		return g
	}
	stores := ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Accounts: selected.UsersRepo}
	g := routes(stores)
	path := "/api/evolution/findings/" + finding.ID
	snooze := map[string]int{"days": 90}
	dismiss := map[string]string{"reason": "reviewed against the original evidence"}
	requestJSONAuthed[map[string]any](t, routes(ExecutionHTTPStorage{}), user, http.MethodPost,
		path+"/snooze", snooze, http.StatusServiceUnavailable)
	withoutEvaluation := stores
	withoutEvaluation.Accounts = struct{ accountstore.Store }{selected.UsersRepo}
	requestJSONAuthed[map[string]any](t, routes(withoutEvaluation), user, http.MethodPost,
		path+"/dismiss", dismiss, http.StatusServiceUnavailable)

	changeMembership := func(store *repo.Store, owner int64, members []domain.ProjectMember) {
		t.Helper()
		current, ok := store.Project(projectID)
		if !ok {
			t.Fatal("project missing before roster update")
		}
		current.OwnerID, current.Members = owner, members
		must(store.PutProject(current))
	}
	viewers := []domain.ProjectMember{{UserID: user.ID, Role: domain.ProjectRoleViewer}}
	changeMembership(selected, user.ID+1000, viewers)
	requestJSONAuthed[map[string]any](t, g, user, http.MethodPost, path+"/snooze", snooze, http.StatusForbidden)
	changeMembership(selected, user.ID, []domain.ProjectMember{})
	changeMembership(env.store, user.ID+1000, viewers)
	requestJSONAuthed[map[string]any](t, g, user, http.MethodPost, path+"/dismiss", dismiss, http.StatusForbidden)
	changeMembership(env.store, user.ID, []domain.ProjectMember{})
	stored, ok := env.store.EvoFinding(finding.ID)
	if !ok || stored.Status != domain.EvoFindingOpen || !stored.SnoozedUntil.IsZero() || stored.CloseNote != "" {
		t.Fatalf("denied mutations changed the finding: %+v", stored)
	}

	before := time.Now().UTC()
	snoozed := requestJSONAuthed[domain.EvoFinding](t, g, user, http.MethodPost, path+"/snooze", snooze, http.StatusOK)
	if snoozed.Status != domain.EvoFindingOpen || snoozed.SnoozedUntil.Before(before.AddDate(0, 0, 30)) ||
		snoozed.SnoozedUntil.After(time.Now().UTC().AddDate(0, 0, 30)) {
		t.Fatalf("authorized snooze did not cap the window at 30 days: %+v", snoozed)
	}
	woken := requestJSONAuthed[domain.EvoFinding](t, g, user, http.MethodPost, path+"/snooze",
		map[string]int{"days": 0}, http.StatusOK)
	if !woken.SnoozedUntil.IsZero() || woken.Status != domain.EvoFindingOpen {
		t.Fatalf("waking the finding did not return it to the queue: %+v", woken)
	}
	closed := requestJSONAuthed[domain.EvoFinding](t, g, user, http.MethodPost, path+"/dismiss", dismiss, http.StatusOK)
	if closed.Status != domain.EvoFindingDismissed || closed.CloseNote != dismiss["reason"] {
		t.Fatalf("authorized dismissal was not recorded: %+v", closed)
	}
	requestJSONAuthed[map[string]any](t, g, user, http.MethodPost, path+"/snooze", snooze, http.StatusConflict)
}
