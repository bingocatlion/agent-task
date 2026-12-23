// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/projectstore"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"
)

type failingEvolutionUsage struct{ runstore.HTTPStore }

func (failingEvolutionUsage) EvolutionReplayTokensSince(string, time.Time) (int64, error) {
	return 0, errors.New("selected replay usage unavailable")
}

type changingEvolutionUsage struct {
	runstore.HTTPStore
	change func() error
}

func (s changingEvolutionUsage) EvolutionReplayTokensSince(projectID string, since time.Time) (int64, error) {
	if err := s.change(); err != nil {
		return 0, err
	}
	return s.HTTPStore.(runstore.EvolutionReplayUsage).EvolutionReplayTokensSince(projectID, since)
}

func TestEvolutionBudgetSelectedStorage(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "evolution-budget-selected-fixture")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *repo.Store {
		t.Helper()
		s, err := repo.OpenTest()
		must(err)
		t.Cleanup(s.Close)
		return s
	}
	primary, selected := open(), open()
	const id = "budget-project"
	const put = "/api/evolution/budget"
	const overview = "/api/evolution/overview?projectId=" + id
	var manager, viewer, outsider, owner domain.User
	for _, s := range []*repo.Store{primary, selected} {
		for i, u := range []*domain.User{&manager, &viewer, &outsider, &owner} {
			login := []string{"budget-manager", "budget-viewer", "budget-outsider", "budget-owner"}[i]
			must(s.PutUser(domain.User{StaffID: 7801 + i, LoginName: login}))
			saved, ok := s.UserByLoginName(login)
			if !ok || u.ID != 0 && u.ID != saved.ID {
				t.Fatalf("inconsistent user %s", login)
			}
			*u = saved
		}
		project := domain.Project{ID: id, Name: "Budget", OwnerID: outsider.ID, Members: []domain.ProjectMember{
			{UserID: manager.ID, Role: domain.ProjectRoleViewer}, {UserID: viewer.ID, Role: domain.ProjectRoleMaintainer},
		}}
		if s == selected {
			project.OwnerID = owner.ID
			project.Members = []domain.ProjectMember{
				{UserID: viewer.ID, Role: domain.ProjectRoleViewer},
				{UserID: manager.ID, Role: domain.ProjectRoleMaintainer},
			}
		}
		must(s.PutProject(project))
	}
	must(primary.PutEvolutionBudget(id, domain.EvoBudgetConfig{DailyTokenLimit: 999}))
	now := time.Now().UTC()
	run := func(s *repo.Store, runID, project, purpose string, total int64, at time.Time) {
		t.Helper()
		must(s.PutRun(domain.Run{ID: runID, Status: "succeeded", WorkflowID: "budget-workflow",
			ExecutionContext: domain.TelemetryContext{ProjectID: project, Purpose: purpose},
			Usage:            domain.TokenUsage{TotalTokens: total}, CreatedAt: at, UpdatedAt: at}))
	}
	const replay = domain.RunPurposeEvolutionReplay
	run(primary, "replay", id, replay, 999, now)
	run(selected, "replay", id, replay, 73, now)
	run(selected, "other", "other-project", replay, 80, now)
	run(selected, "business", id, "", 120, now)
	run(selected, "expired", id, replay, 200, now.AddDate(0, 0, -40))

	routerFor := func(stores ExecutionHTTPStorage) http.Handler {
		t.Helper()
		execution := engine.New(primary, runtime.NewManager(t.TempDir()))
		router, bg := NewWithNotificationsAndBackground(t.Context(), primary, execution, nil, "", "", notification.New(primary), BackgroundOptions{ExecutionStorage: stores})
		t.Cleanup(bg.Stop)
		return router
	}
	stores := ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Accounts: selected.UsersRepo}
	router := routerFor(stores)
	payload := map[string]any{"projectId": id, "dailyTokenLimit": 70, "monthlyTokenLimit": 100}
	requestJSONAuthed[map[string]string](t, router, outsider, http.MethodGet, overview, nil, http.StatusForbidden)
	// Selected ownership alone cannot disclose the primary overview.
	requestJSONAuthed[map[string]string](t, router, owner, http.MethodGet, overview, nil, http.StatusForbidden)
	for _, u := range []domain.User{viewer, outsider} {
		requestJSONAuthed[map[string]string](t, router, u, http.MethodPut, put, payload, http.StatusForbidden)
	}
	before := requestJSONAuthed[domain.EvoOverview](t, router, viewer, http.MethodGet, overview, nil, http.StatusOK)
	if before.Budget.DailyTokenLimit != 0 || before.Budget.DailyUsedTokens != 73 || before.Budget.Exceeded {
		t.Fatalf("legacy project budget: %+v", before.Budget)
	}
	got := requestJSONAuthed[domain.EvoBudgetStatus](t, router, manager, http.MethodPut, put, payload, http.StatusOK)
	if got.DailyTokenLimit != 70 || got.MonthlyTokenLimit != 100 || got.DailyUsedTokens != 73 || got.MonthlyUsedTokens != 73 || !got.DailyExceeded || !got.Exceeded || got.MonthlyExceeded {
		t.Fatalf("selected budget: %+v", got)
	}
	after := requestJSONAuthed[domain.EvoOverview](t, router, viewer, http.MethodGet, overview, nil, http.StatusOK)
	if after.Budget != got {
		t.Fatalf("overview budget: %+v", after.Budget)
	}

	payload["dailyTokenLimit"] = 20
	failing := stores
	failing.Runs = failingEvolutionUsage{selected.RunsRepo}
	d := &deps{repo: primary}
	failing.configure(d)
	if blocked := newEvolutionHandlers(d).projectBudgetStatus(id, now); !blocked.Exceeded || blocked.Reason != budgetUnavailable {
		t.Fatalf("unavailable accounting must pause automatic work: %+v", blocked)
	}
	unavailable := routerFor(failing)
	requestJSONAuthed[map[string]string](t, unavailable, viewer, http.MethodGet, overview, nil, http.StatusServiceUnavailable)
	requestJSONAuthed[map[string]string](t, unavailable, manager, http.MethodPut, put, payload, http.StatusServiceUnavailable)
	for _, incomplete := range []ExecutionHTTPStorage{
		{Projects: selected.ProjectsRepo, Runs: struct{ runstore.HTTPStore }{selected.RunsRepo}},
		{Projects: struct{ projectstore.TeamStore }{selected.ProjectsRepo}, Runs: selected.RunsRepo},
		{Projects: selected.ProjectsRepo},
	} {
		requestJSONAuthed[map[string]string](t, routerFor(incomplete), manager, http.MethodPut, put, payload, http.StatusServiceUnavailable)
	}
	// The selected usage store changes the roster after the handler's access
	// check, before the budget transaction. The current role controls the write.
	roleChanged := stores
	roleChanged.Runs = changingEvolutionUsage{HTTPStore: selected.RunsRepo, change: sync.OnceValue(func() error {
		p, ok := selected.Project(id)
		if !ok {
			return errors.New("budget project is missing")
		}
		for i := range p.Members {
			if p.Members[i].UserID == manager.ID {
				p.Members[i].Role = domain.ProjectRoleViewer
			}
		}
		return selected.PutProject(p)
	})}
	requestJSONAuthed[map[string]string](t, routerFor(roleChanged), manager, http.MethodPut, put, payload, http.StatusForbidden)

	archived := time.Now().UTC()
	if err := selected.SetProjectArchived(id, &archived, owner.ID); err != nil {
		t.Fatal(err)
	}
	requestJSONAuthed[map[string]string](t, router, owner, http.MethodPut, put, payload, http.StatusNotFound)

	if p, ok := selected.Project(id); !ok || p.EvolutionBudget == nil || p.EvolutionBudget.UpdatedBy != manager.ID || p.EvolutionBudget.DailyTokenLimit != 70 {
		t.Fatalf("selected settings: %+v", p.EvolutionBudget)
	}
	if p, ok := primary.Project(id); !ok || p.EvolutionBudget == nil || p.EvolutionBudget.DailyTokenLimit != 999 {
		t.Fatalf("primary settings: %+v", p.EvolutionBudget)
	}
}

func TestEvolutionBudgetPrimaryUsageFailure(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "evolution-budget-primary-fixture")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err := store.PutUser(domain.User{StaffID: 7801, LoginName: "budget-primary-owner"}); err != nil {
		t.Fatal(err)
	}
	owner, found := store.UserByLoginName("budget-primary-owner")
	if !found {
		t.Fatal("missing budget fixture owner")
	}
	const projectID = "budget-project"
	if err := store.PutProject(domain.Project{ID: projectID, Name: "Budget", OwnerID: owner.ID}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutEvolutionBudget(projectID, domain.EvoBudgetConfig{DailyTokenLimit: 100}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := store.PutRun(domain.Run{
		ID: "historical-budget-replay", Status: "succeeded", WorkflowID: "budget-workflow", CreatedAt: now,
		ExecutionContext: domain.TelemetryContext{ProjectID: projectID, Purpose: domain.RunPurposeEvolutionReplay},
		Nodes: map[string]*domain.NodeRun{
			"recorded-usage": {NodeID: "recorded-usage", Usage: domain.TokenUsage{TotalTokens: 25}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	execution := engine.New(store, runtime.NewManager(t.TempDir()))
	router, bg := NewWithNotificationsAndBackground(t.Context(), store, execution, nil, "", "", notification.New(store), BackgroundOptions{})
	t.Cleanup(bg.Stop)
	const path = "/api/evolution/budget"
	payload := map[string]any{"projectId": projectID, "dailyTokenLimit": 120}
	h := newEvolutionHandlers(&deps{repo: store})
	if status := h.projectBudgetStatus(projectID, now); status.DailyUsedTokens != 25 || status.Exceeded {
		t.Fatalf("historical node usage was not counted: %+v", status)
	}
	requestJSONAuthed[domain.EvoBudgetStatus](t, router, owner, http.MethodPut, path, payload, http.StatusOK)

	cases := []struct{ table, disable, restore string }{
		{"runs", "ALTER TABLE runs RENAME TO unavailable_budget_runs", "ALTER TABLE unavailable_budget_runs RENAME TO runs"},
		{"run_nodes", "ALTER TABLE run_nodes RENAME TO unavailable_budget_nodes", "ALTER TABLE unavailable_budget_nodes RENAME TO run_nodes"},
	}
	for _, tc := range cases {
		t.Run(tc.table, func(t *testing.T) {
			if err := store.DB.Exec(tc.disable).Error; err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := store.DB.Exec(tc.restore).Error; err != nil {
					t.Error(err)
				}
			})
			unavailable := map[string]any{"projectId": projectID, "dailyTokenLimit": 300}
			requestJSONAuthed[map[string]string](t, router, owner, http.MethodPut, path, unavailable, http.StatusServiceUnavailable)
			project, found := store.Project(projectID)
			if !found || project.EvolutionBudget == nil || project.EvolutionBudget.DailyTokenLimit != 120 {
				t.Fatalf("unavailable accounting changed the stored budget: %+v", project.EvolutionBudget)
			}
			if status := h.projectBudgetStatus(projectID, now); !status.Exceeded || status.Reason != budgetUnavailable {
				t.Fatalf("unavailable primary accounting must pause automatic work: %+v", status)
			}
		})
	}
}
