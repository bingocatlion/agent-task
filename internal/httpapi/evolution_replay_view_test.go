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

func TestEvolutionReplayCompareReadsSelectedRunsAndLegacyIssueScope(t *testing.T) {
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
	const proposalID, replayID = "evp-selected-comparison", "evr-selected-comparison"
	const sourceID, runID, issueID = "selected-source", "selected-replay", "selected-replay-legacy-issue"
	p, _ := env.store.Project(projectID)
	must(selected.PutProject(p))
	must(selected.PutIssue(domain.Issue{ID: issueID, ProjectID: projectID, Title: "Selected issue"}))
	must(env.store.PutIssue(domain.Issue{ID: issueID, ProjectID: "foreign-project", Title: "Primary issue"}))
	missingProject := domain.TelemetryContext{IssueID: issueID}
	for _, fixture := range []struct {
		store *repo.Store
		input string
	}{
		{env.store, "Primary input"},
		{selected, "Selected input"},
	} {
		must(fixture.store.PutRun(domain.Run{ID: sourceID, Input: fixture.input, WorkflowID: env.wf.ID, WorkflowSnapshot: env.wf,
			Status: "succeeded", ExecutionContext: missingProject,
			Nodes: map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "succeeded"}}}))
	}
	replay := domain.Run{ID: runID, WorkflowID: env.wf.ID, WorkflowSnapshot: env.wf, Status: "failed",
		ExecutionContext: domain.TelemetryContext{ProjectID: projectID, Purpose: domain.RunPurposeEvolutionReplay, EvolutionReplayID: replayID},
		Nodes:            map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "failed", Error: "Selected replay output"}},
	}
	must(selected.PutRun(replay))
	env.seedValidatingProposal(t, proposalID)
	must(env.store.PutEvoReplay(domain.EvoReplay{ID: replayID, ProposalID: proposalID, ProjectID: projectID, SourceRunID: sourceID, RunID: runID}))
	d := &deps{repo: env.store}
	ExecutionHTTPStorage{Runs: selected.RunsRepo, Projects: selected.ProjectsRepo}.configure(d)
	router := gin.New()
	registerEvolutionRoutes(router, newEvolutionHandlers(d))
	path := "/api/evolution/proposals/" + proposalID + "/replays/" + replayID + "/compare"
	view := requestJSONAuthed[evoReplayCompare](t, router, env.user, http.MethodGet, path, nil, http.StatusOK)
	if view.Input != "Selected input" || len(view.Nodes) != 1 || view.Nodes[0].Replay == nil || view.Nodes[0].Replay.Reason != "Selected replay output" {
		t.Fatalf("comparison = %+v", view)
	}
	replay.ID, replay.ExecutionContext.ProjectID = "foreign-replay", "foreign-project"
	must(selected.PutRun(replay))
	must(env.store.PutEvoReplay(domain.EvoReplay{ID: replayID, ProposalID: proposalID, ProjectID: projectID, SourceRunID: sourceID, RunID: replay.ID}))
	requestJSONAuthed[map[string]any](t, router, env.user, http.MethodGet, path, nil, http.StatusForbidden)
	selected.Close()
	// Keep project authorization available so the request reaches the failed
	// selected run database.
	d.projectAccess, d.projectSettings = env.store.ProjectsRepo, env.store.ProjectsRepo
	requestJSONAuthed[map[string]any](t, router, env.user, http.MethodGet, path, nil, http.StatusServiceUnavailable)
}

func TestEvolutionReplayCompareListsNodeChanges(t *testing.T) {
	env := newEvoTestEnv(t)
	env.seedRun(t, "evo-cmp-src", "succeeded", "succeeded", "")
	wf := env.wf
	wf.Nodes = append([]domain.WorkflowNode{{ID: "design", Name: "方案设计", Type: "agent"}}, wf.Nodes...)
	for i := range wf.Nodes {
		if wf.Nodes[i].ID == "code" {
			wf.Nodes[i].Name, wf.Nodes[i].RejectTo, wf.Nodes[i].MaxReworks = "独立评审", "design", 1
		}
	}
	env.seedValidatingProposal(t, "evp-cmp")
	env.seedReplay(t, "evp-cmp", "evo-cmp-src", domain.Run{ID: "evo-cmp-replay", WorkflowID: wf.ID, Status: "succeeded", WorkflowSnapshot: wf,
		Nodes: map[string]*domain.NodeRun{
			"design": {NodeID: "design", Status: "succeeded", ReworkCount: 1},
			"code":   {NodeID: "code", Status: "succeeded", GateResult: &domain.GateResult{Decision: "pass", Reason: "补齐了 e2e 用例"}},
		}})
	env.h.sweepProposal(domain.EvoProposal{ID: "evp-cmp"}, time.Now().UTC())
	replays := env.store.EvoReplays("evp-cmp")
	if len(replays) != 1 {
		t.Fatalf("replays = %+v", replays)
	}

	got := requestJSONAuthed[evoReplayCompare](t, env.router, env.user, http.MethodGet, "/api/evolution/proposals/evp-cmp/replays/"+replays[0].ID+"/compare", nil, http.StatusOK)
	if got.SourceRunID != "evo-cmp-src" || got.RunID != "evo-cmp-replay" || !strings.Contains(got.Input, "实现登录页") || len(got.Nodes) != 2 {
		t.Fatalf("compare = %+v", got)
	}
	design, code := got.Nodes[0], got.Nodes[1]
	if design.ID != "design" || design.Source != nil || design.Replay == nil || design.Replay.Rework != 1 || !design.Changed || design.Shaped {
		t.Fatalf("design = %+v", design)
	}
	if code.ID != "code" || !code.Shaped || code.Source == nil || code.Replay == nil || code.Replay.Decision != "pass" || code.Replay.Reason != "补齐了 e2e 用例" || !code.Changed {
		t.Fatalf("code = %+v", code)
	}

	requestJSONAuthed[map[string]any](t, env.router, env.user, http.MethodGet, "/api/evolution/proposals/evp-cmp/replays/nope/compare", nil, http.StatusNotFound)
}

func TestEvolutionReplayCompareRejectsOtherProjectRuns(t *testing.T) {
	for _, side := range []string{"source", "replay"} {
		t.Run(side, func(t *testing.T) {
			env := newEvoTestEnv(t)
			env.seedValidatingProposal(t, "evp-private")
			for _, runSide := range []string{"source", "replay"} {
				projectID := "evo-p"
				if runSide == side {
					projectID = "other-project"
				}
				run := domain.Run{ID: "evo-private-" + runSide, WorkflowID: env.wf.ID, Status: "succeeded", WorkflowSnapshot: env.wf,
					ExecutionContext: domain.TelemetryContext{ProjectID: projectID}}
				if err := env.store.PutRun(run); err != nil {
					t.Fatal(err)
				}
			}
			if err := env.store.PutEvoReplay(domain.EvoReplay{ID: "evr-evo-private-replay", ProposalID: "evp-private", ProjectID: "evo-p", SourceRunID: "evo-private-source", RunID: "evo-private-replay"}); err != nil {
				t.Fatal(err)
			}
			requestJSONAuthed[map[string]any](t, env.router, env.user, http.MethodGet, "/api/evolution/proposals/evp-private/replays/evr-evo-private-replay/compare", nil, http.StatusForbidden)
		})
	}
}
