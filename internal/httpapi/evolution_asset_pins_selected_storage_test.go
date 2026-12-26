// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

type evolutionPinRunAccessFixture struct {
	*repo.RunsRepo
	afterRead func()
}

func (f *evolutionPinRunAccessFixture) RunAccess(id string) (runstore.Access, bool, error) {
	scope, found, err := f.RunsRepo.RunAccess(id)
	if f.afterRead != nil && found && err == nil {
		move := f.afterRead
		f.afterRead = nil
		move()
	}
	return scope, found, err
}

func TestEvolutionAssetPinsUseSelectedRunAuthorization(t *testing.T) {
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
	user := func(login string, staffID int) domain.User {
		t.Helper()
		must(env.store.PutUser(domain.User{LoginName: login, StaffID: staffID}))
		identity, found := env.store.UserByLoginName(login)
		if !found || identity.ID <= 0 {
			t.Fatal("missing test identity", login)
		}
		return identity
	}
	viewer := user("evo-pin-viewer", 7101)
	outsider := user("evo-pin-outsider", 7102)
	for _, store := range []*repo.Store{env.store, selected} {
		must(store.PutProject(domain.Project{ID: "pin-project", Name: "Visible project", OwnerID: env.user.ID,
			Members: []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}))
		must(store.PutProject(domain.Project{ID: "pin-foreign", Name: "Foreign project", OwnerID: outsider.ID}))
	}

	const visibleID, missingID, foreignID, privateID, historicalID = "pin-visible", "pin-missing", "pin-foreign-run", "pin-private", "pin-historical"
	seed := func(store *repo.Store, id, kind string, execution domain.TelemetryContext) {
		t.Helper()
		must(store.PutRun(domain.Run{ID: id, Kind: kind, WorkflowID: env.wf.ID, Status: "succeeded", ExecutionContext: execution}))
	}
	seed(selected, visibleID, "", domain.TelemetryContext{ProjectID: "pin-project"})
	seed(selected, foreignID, "", domain.TelemetryContext{ProjectID: "pin-foreign"})
	seed(selected, privateID, domain.RunKindWorkspace, domain.TelemetryContext{ResponsibleUserID: env.user.ID})
	seed(env.store, missingID, "", domain.TelemetryContext{ProjectID: "pin-project"})
	seed(env.store, foreignID, "", domain.TelemetryContext{ProjectID: "pin-project"})
	issue := domain.Issue{ID: "pin-linked-issue", ProjectID: "pin-project", Title: "Historical run"}
	must(selected.PutIssue(issue))
	seed(selected, historicalID, "", domain.TelemetryContext{IssueID: issue.ID})
	// Current admission stamps the Issue project when it creates a Run.
	// Restore the pre-admission row shape to exercise the legacy Issue lookup.
	must(selected.DB.Exec(`UPDATE runs SET execution_context=json_remove(CAST(execution_context AS TEXT), '$.projectId'),
		quota_project_id=NULL WHERE id=?`, historicalID).Error)
	if run, found := selected.RunState(historicalID); !found || run.ExecutionContext.ProjectID != "" || run.ExecutionContext.IssueID != issue.ID {
		t.Fatal("the historical fixture must carry only the original Issue reference")
	}
	if scope, found, err := selected.RunAccess(historicalID); err != nil || !found || scope.ProjectID != issue.ProjectID {
		t.Fatalf("the selected store did not resolve the historical Issue scope: %+v, %v", scope, err)
	}
	for _, id := range []string{visibleID, missingID, foreignID, privateID, historicalID} {
		must(env.store.PutRunAssetPins([]domain.RunAssetPin{{RunID: id, AssetKind: domain.EvoAssetAgent,
			AssetID: env.agent.ID, Version: 3, Hash: domain.ContentHash(env.agent.Prompt)}}))
	}

	runAccess := &evolutionPinRunAccessFixture{RunsRepo: selected.RunsRepo}
	deps := &deps{repo: env.store}
	ExecutionHTTPStorage{Runs: runAccess, Projects: selected.ProjectsRepo}.configure(deps)
	router := gin.New()
	router.Use(deps.runWriteGuard())
	registerEvolutionRoutes(router, newEvolutionHandlers(deps))
	path := func(id string) string { return "/api/runs/" + id + "/asset-pins" }
	for _, tc := range []struct {
		id   string
		user domain.User
	}{
		{visibleID, viewer}, {historicalID, viewer}, {privateID, env.user},
	} {
		pins := requestJSONAuthed[[]domain.RunAssetPin](t, router, tc.user, http.MethodGet, path(tc.id), nil, http.StatusOK)
		if len(pins) != 1 || pins[0].RunID != tc.id || pins[0].Version != 3 || pins[0].AssetID != env.agent.ID {
			t.Fatalf("wrong pins for %s: %+v", tc.id, pins)
		}
	}
	requestJSONAuthed[map[string]string](t, router, viewer, http.MethodGet, path(missingID), nil, http.StatusNotFound)
	requestJSONAuthed[map[string]string](t, router, viewer, http.MethodGet, path(foreignID), nil, http.StatusForbidden)
	requestJSONAuthed[map[string]string](t, router, viewer, http.MethodGet, path(privateID), nil, http.StatusForbidden)

	runAccess.afterRead = func() {
		issue.ProjectID = "pin-foreign"
		must(selected.PutIssue(issue))
		scope, found, err := selected.RunAccess(historicalID)
		must(err)
		if !found || scope.ProjectID != issue.ProjectID {
			t.Fatalf("the fixture did not change the selected run scope: %+v", scope)
		}
	}
	requestJSONAuthed[map[string]string](t, router, viewer, http.MethodGet, path(historicalID), nil, http.StatusForbidden)
	requestJSONAuthed[map[string]string](t, router, outsider, http.MethodGet, path(visibleID), nil, http.StatusForbidden)

	must(env.store.DB.Exec("ALTER TABLE run_asset_pins RENAME TO unavailable_run_asset_pins").Error)
	requestJSONAuthed[map[string]string](t, router, viewer, http.MethodGet, path(visibleID), nil, http.StatusServiceUnavailable)
}
