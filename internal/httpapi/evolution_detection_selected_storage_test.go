// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"net/http"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

func TestEvolutionSOPDetectionSelectedStorage(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	primary := newEvoTestEnv(t)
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
	const model = "codebuddy:claude-sonnet-5"
	const settingURL = "/api/evolution/sop-detection?projectId=" + projectID
	const overviewURL = "/api/evolution/overview?projectId=" + projectID
	var member, viewer domain.User
	for _, store := range []*repo.Store{primary.store, selected} {
		must(store.PutUser(domain.User{StaffID: primary.user.StaffID, LoginName: primary.user.LoginName}))
		must(store.PutUser(domain.User{StaffID: 4010, LoginName: "sop-detector-member"}))
		must(store.PutUser(domain.User{StaffID: 4011, LoginName: "sop-detector-viewer"}))
		owner, _ := store.UserByLoginName(primary.user.LoginName)
		m, _ := store.UserByLoginName("sop-detector-member")
		v, _ := store.UserByLoginName("sop-detector-viewer")
		if member.ID != 0 && (member.ID != m.ID || viewer.ID != v.ID) {
			t.Fatal("fixture identities differ between stores")
		}
		member, viewer = m, v
		project, _ := store.Project(projectID)
		project.ID, project.Name, project.OwnerID = projectID, "SOP project", owner.ID
		project.Members = []domain.ProjectMember{{UserID: member.ID, Role: domain.ProjectRoleMember}, {UserID: viewer.ID, Role: domain.ProjectRoleViewer}}
		must(store.PutProject(project))
	}
	// Only the selected account has credentials for the requested model.
	_, err = selected.UpdateUserCredentials(member.ID, repo.UserCredentialUpdate{CodeBuddyAPIKey: "ck_selected_fixture"})
	must(err)
	build := func(stores ExecutionHTTPStorage) (*evolutionHandlers, http.Handler) {
		d := &deps{repo: primary.store, accountStore: primary.store.UsersRepo}
		stores.configure(d)
		h := newEvolutionHandlers(d)
		router := gin.New()
		registerEvolutionRoutes(router, h)
		return h, router
	}
	stores := ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Accounts: selected.UsersRepo}
	h, router := build(stores)
	enable := domain.EvoSOPDetectionSetting{Enabled: true, Model: model}
	requestJSONAuthed[map[string]string](t, router, viewer, http.MethodPut, settingURL, enable, http.StatusForbidden)
	for _, incomplete := range []ExecutionHTTPStorage{
		{Accounts: selected.UsersRepo},
		{Projects: selected.ProjectsRepo, Accounts: selected.UsersRepo},
		{Runs: selected.RunsRepo, Accounts: selected.UsersRepo},
		{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo},
		{Projects: struct{ projectstore.TeamStore }{selected.ProjectsRepo}, Runs: selected.RunsRepo, Accounts: selected.UsersRepo},
		{Projects: selected.ProjectsRepo, Runs: struct{ runstore.HTTPStore }{selected.RunsRepo}, Accounts: selected.UsersRepo},
	} {
		unavailable, unavailableRouter := build(incomplete)
		requestJSONAuthed[map[string]string](t, unavailableRouter, member, http.MethodPut, settingURL, enable, http.StatusServiceUnavailable)
		unavailable.sweepSOPDetections(t.Context(), func(context.Context, string, domain.SOPDetectionConfig, domain.Run) (domain.RunEvalResult, error) {
			t.Fatal("incomplete cohort ran a detection")
			return domain.RunEvalResult{}, nil
		})
	}
	requestJSONAuthed[domain.EvoSOPDetectionSetting](t, router, member, http.MethodPut, settingURL, enable, http.StatusOK)
	p, found := selected.Project(projectID)
	if !found || p.SOPDetection == nil || p.SOPDetection.ConfiguredBy != member.ID {
		t.Fatalf("selected setting = %+v", p.SOPDetection)
	}
	now := p.SOPDetection.EnabledAt
	must(primary.store.PutSOPDetection(projectID, domain.SOPDetectionConfig{Enabled: true, Model: "primary-model", EnabledAt: now, ConfiguredBy: member.ID}))
	view := requestJSONAuthed[domain.EvoOverview](t, router, viewer, http.MethodGet, overviewURL, nil, http.StatusOK)
	if view.SOPDetection != enable {
		t.Fatalf("overview detection = %+v", view.SOPDetection)
	}
	seed := func(store *repo.Store, id, project, input string) domain.Run {
		t.Helper()
		run := domain.Run{ID: id, WorkflowID: primary.wf.ID, WorkflowSnapshot: primary.wf, Status: "succeeded", Input: input,
			ExecutionContext: domain.TelemetryContext{ProjectID: project}, CreatedAt: now.Add(time.Second), UpdatedAt: now.Add(time.Second),
			Nodes:  map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "succeeded"}},
			Events: []domain.RunEvent{{ID: id + "-node-started", RunID: id, Type: "node.started", NodeID: "code", Timestamp: now.Add(time.Second)}},
		}
		must(store.PutRun(run))
		return run
	}
	const selectedID = "selected-detection-run"
	seed(primary.store, "primary-only", projectID, "primary only")
	seed(primary.store, selectedID, "foreign-primary-project", "foreign primary run")
	seed(selected, selectedID, projectID, "selected evidence")
	seed(selected, "foreign-selected-run", "foreign-selected-project", "foreign selected run")
	var seen []string
	evaluate := func(_ context.Context, project string, config domain.SOPDetectionConfig, run domain.Run) (domain.RunEvalResult, error) {
		seen = append(seen, run.ID)
		if project != projectID || config.ConfiguredBy != member.ID || config.Model != model {
			t.Fatalf("unexpected detection config: %s %+v", project, config)
		}
		if len(run.Events) != 1 || run.Events[0].Type != "node.started" {
			t.Fatalf("missing selected run events: %+v", run.Events)
		}
		return domain.RunEvalResult{Findings: []domain.RunEvalFinding{{NodeID: "code", Dimension: "tool", Message: "selected detection evidence"}}}, nil
	}
	h.sweepSOPDetections(t.Context(), evaluate)
	h.sweepSOPDetections(t.Context(), evaluate)
	if !slices.Equal(seen, []string{selectedID}) {
		t.Fatalf("selected evaluations = %v", seen)
	}
	if rec, ok := selected.RunEval(domain.SOPDetectionEvalID(selectedID)); !ok || rec.Status != domain.RunEvalSucceeded {
		t.Fatalf("selected result = %+v", rec)
	}
	if _, found := primary.store.RunEval(domain.SOPDetectionEvalID(selectedID)); found {
		t.Fatal("selected detection was written to primary run history")
	}
	findings := primary.store.EvoFindings(projectID, domain.EvoFindingOpen)
	if len(findings) != 1 || !findings[0].SelectedSOPDetection || !slices.Equal(findings[0].SampleRunIDs, []string{selectedID}) {
		t.Fatalf("primary findings = %+v", findings)
	}
	f := findings[0]
	evidence := requestJSONAuthed[struct{ Items []evoFindingRun }](t, router, viewer, http.MethodGet, "/api/evolution/findings/"+f.ID+"/runs?cluster="+f.Clusters[0].ID, nil, http.StatusOK)
	if len(evidence.Items) != 1 || evidence.Items[0].IssueTitle != "selected evidence" {
		t.Fatalf("finding evidence = %+v", evidence)
	}
	if fs := selected.EvoFindings(projectID); len(fs) != 0 {
		t.Fatalf("findings written to execution database: %+v", fs)
	}

	// Policy-only runs still resolve the selected model and persist in the
	// selected queue when the project-wide setting is off.
	disabled := requestJSONAuthed[domain.EvoSOPDetectionSetting](t, router, member, http.MethodPut, settingURL, domain.EvoSOPDetectionSetting{}, http.StatusOK)
	if disabled.Enabled || disabled.Model != model {
		t.Fatalf("disabled setting = %+v", disabled)
	}
	must(primary.store.PutEvoSOPPolicy(domain.EvoSOPPolicy{ProjectID: projectID, WorkflowID: primary.wf.ID, Enabled: true, UpdatedBy: member.ID}))
	seed(selected, "policy-only", projectID, "policy evidence")
	h.sweepSOPDetections(t.Context(), evaluate)
	if !slices.Equal(seen, []string{selectedID, "policy-only"}) {
		t.Fatalf("selected policy sweep = %v", seen)
	}

	// Primary authority may be revoked after the model call but before publish.
	seed(selected, "role-revoked", projectID, "must not be published")
	h.sweepSOPDetections(t.Context(), func(ctx context.Context, project string, config domain.SOPDetectionConfig, run domain.Run) (domain.RunEvalResult, error) {
		p, _ := primary.store.Project(projectID)
		for i := range p.Members {
			if p.Members[i].UserID == member.ID {
				p.Members[i].Role = domain.ProjectRoleViewer
			}
		}
		must(primary.store.PutProject(p))
		return evaluate(ctx, project, config, run)
	})
	if rec, ok := selected.RunEval(domain.SOPDetectionEvalID("role-revoked")); !ok || rec.Status != domain.RunEvalRunning {
		t.Fatalf("revoked authority claim = %+v", rec)
	}
	for _, f := range primary.store.EvoFindings(projectID) {
		if slices.Contains(f.SampleRunIDs, "role-revoked") {
			t.Fatalf("finding published after primary write authority was revoked: %+v", f)
		}
	}
}
