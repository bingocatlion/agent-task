// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func TestEvolutionSOPUsesSelectedWorkflowCatalog(t *testing.T) {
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
	project := domain.Project{ID: projectID, Name: "Evolution", OwnerID: env.user.ID}
	must(env.store.PutProject(project))
	must(selected.PutProject(project))

	wf := env.wf
	wf.Name = "Selected live LOOP"
	must(selected.PutWorkflow(wf))
	noRuns := wf
	noRuns.ID, noRuns.Name = "selected-new-loop", "Selected new LOOP"
	must(selected.PutWorkflow(noRuns))
	foreign := wf
	foreign.ID, foreign.ProjectID = "primary-only-loop", projectID
	must(env.store.PutWorkflow(foreign))
	historical := wf
	historical.ID, historical.Name = "selected-retired-loop", "Selected historical LOOP"
	seed := func(wf domain.WorkflowDefinition, runID string) {
		t.Helper()
		now := time.Now().UTC()
		must(selected.PutRun(domain.Run{
			ID: runID, WorkflowID: wf.ID, WorkflowSnapshot: wf, Status: "succeeded",
			ExecutionContext: domain.TelemetryContext{ProjectID: projectID},
			CreatedAt:        now, UpdatedAt: now,
			Nodes: map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "succeeded"}},
		}))
	}
	seed(wf, "sop-selected-history")
	seed(historical, "sop-retired-history")

	d := &deps{repo: env.store}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Workflows: selected.CatalogRepo}.configure(d)
	router := gin.New()
	registerEvolutionRoutes(router, newEvolutionHandlers(d))
	const base = "/api/evolution/sops"
	const query = "?projectId=" + projectID
	detailPath := base + "/" + wf.ID + query
	policyPath := base + "/" + wf.ID + "/policy"
	detail := requestJSONAuthed[domain.EvoSOPDetail](t, router, env.user, http.MethodGet, detailPath, nil, http.StatusOK)
	if detail.WorkflowName != wf.Name || detail.LatestMetrics.Runs != 1 {
		t.Fatalf("selected workflow or run missing: name=%q runs=%d", detail.WorkflowName, detail.LatestMetrics.Runs)
	}
	list := requestJSONAuthed[[]domain.EvoSOPSummary](t, router, env.user, http.MethodGet, base+query, nil, http.StatusOK)
	names := make(map[string]string)
	for _, item := range list {
		names[item.WorkflowID] = item.WorkflowName
	}
	if len(names) != 3 || names[wf.ID] != wf.Name || names[noRuns.ID] != noRuns.Name || names[historical.ID] != historical.Name {
		t.Fatalf("unexpected project catalog: %v", names)
	}
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, base+"/"+foreign.ID+query, nil, http.StatusNotFound)
	requestJSONAuthed[domain.EvoSOPPolicy](t, router, env.user, http.MethodPut, policyPath,
		map[string]any{"projectId": projectID, "enabled": false, "batchSize": 11}, http.StatusOK)

	moved := wf
	moved.ProjectID = "foreign-selected-project"
	must(selected.PutWorkflow(moved))
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, detailPath, nil, http.StatusNotFound)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodPut, policyPath,
		map[string]any{"projectId": projectID, "batchSize": 18}, http.StatusNotFound)
	list = requestJSONAuthed[[]domain.EvoSOPSummary](t, router, env.user, http.MethodGet, base+query, nil, http.StatusOK)
	for _, item := range list {
		if item.WorkflowID == moved.ID {
			t.Fatal("a stale Run snapshot admitted a moved workflow")
		}
	}

	must(selected.DB.Exec("ALTER TABLE workflows RENAME TO temporarily_unavailable_workflows").Error)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, base+query, nil, http.StatusServiceUnavailable)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, base+"/"+historical.ID+query, nil, http.StatusServiceUnavailable)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodPut, policyPath,
		map[string]any{"projectId": projectID, "batchSize": 18}, http.StatusServiceUnavailable)
	must(selected.DB.Exec("ALTER TABLE temporarily_unavailable_workflows RENAME TO workflows").Error)
	must(selected.DB.Exec("ALTER TABLE runs RENAME TO temporarily_unavailable_runs").Error)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodPost, base+"/"+wf.ID+"/baseline/reset",
		map[string]string{"projectId": projectID}, http.StatusServiceUnavailable)
	saved, found := env.store.EvoSOPPolicyStored(projectID, wf.ID)
	if !found || saved.BatchSize != 11 {
		t.Fatal("an unavailable or foreign catalog changed the project policy")
	}
}

func TestEvolutionSOPEvaluationUsesSelectedRunStore(t *testing.T) {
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
	const runID = "evaluation-run-with-primary-shadow"
	project := domain.Project{ID: projectID, Name: "Evolution", OwnerID: env.user.ID}
	wf := env.wf
	now := time.Now().UTC()
	run := domain.Run{
		ID: runID, WorkflowID: wf.ID, WorkflowSnapshot: wf, Status: "succeeded",
		ExecutionContext: domain.TelemetryContext{ProjectID: projectID},
		CreatedAt:        now, UpdatedAt: now,
		Nodes: map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "succeeded"}},
	}
	seed := func(store *repo.Store, score int, summary string) {
		t.Helper()
		must(store.PutProject(project))
		must(store.PutWorkflow(wf))
		must(store.PutRun(run))
		must(store.PutRunEval(domain.RunEvalRecord{
			ID: "manual-evaluation", RunID: runID, Status: domain.RunEvalSucceeded,
			Score: score, CreatedAt: now,
		}))
		must(store.PutRunEval(domain.RunEvalRecord{
			ID: domain.SOPDetectionEvalID(runID), RunID: runID, Status: domain.RunEvalSucceeded,
			SOPDetection: true, CreatedAt: now, Result: domain.RunEvalResult{Summary: summary},
		}))
	}
	const selectedSummary = "selected assessment witness"
	seed(env.store, 12, "primary assessment shadow")
	seed(selected, 89, selectedSummary)
	must(env.store.PutEvoFinding(domain.EvoFinding{
		ID: "prior-open-finding", ProjectID: projectID, Status: domain.EvoFindingOpen,
		AssetKind: domain.EvoAssetAgent, AssetID: env.agent.ID, UpdatedAt: now, CreatedAt: now,
	}))

	d := &deps{repo: env.store}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Workflows: selected.CatalogRepo}.configure(d)
	h := newEvolutionHandlers(d)
	router := gin.New()
	registerEvolutionRoutes(router, h)
	const base = "/api/evolution/sops"
	const query = "?projectId=" + projectID
	detailPath := base + "/" + wf.ID + query
	detail := requestJSONAuthed[domain.EvoSOPDetail](t, router, env.user, http.MethodGet, detailPath, nil, http.StatusOK)
	if !strings.Contains(detail.LastRunNote, selectedSummary) {
		t.Fatalf("detail did not use selected detection: %q", detail.LastRunNote)
	}
	evals, _, err := h.loadSOPRunEvals([]domain.Run{run})
	must(err)
	if evals[runID].Score != 89 {
		t.Fatalf("manual evaluation from selected store missing: %+v", evals[runID])
	}
	must(selected.DB.Exec("ALTER TABLE run_evals RENAME TO temporarily_unavailable_run_evals").Error)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, detailPath, nil, http.StatusServiceUnavailable)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodGet, base+query, nil, http.StatusServiceUnavailable)
	requestJSONAuthed[map[string]string](t, router, env.user, http.MethodPost, "/api/evolution/diagnose",
		map[string]string{"projectId": projectID}, http.StatusServiceUnavailable)
	if finding, found := env.store.EvoFinding("prior-open-finding"); !found || finding.Status != domain.EvoFindingOpen {
		t.Fatal("diagnosis with unavailable run evidence changed the existing finding")
	}
}
