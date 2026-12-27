// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"

	"github.com/gin-gonic/gin"
)

func TestEvolutionRuleReplayUsesSelectedRuntimeScope(t *testing.T) {
	exerciseEvolutionRuleReplayRuntimeScope(t, cvAStore(t))
}

func exerciseEvolutionRuleReplayRuntimeScope(t *testing.T, selected *repo.Store) {
	t.Helper()
	env := newEvoTestEnv(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	project, found := env.store.Project(env.wf.ProjectID)
	if !found {
		t.Fatal("fixture project missing")
	}
	must(selected.PutProject(project))
	rule := domain.RuleDefinition{ID: "selected-replay-rule", Name: "Replay rule", ProjectID: project.ID, Content: "Original rule"}
	must(env.store.PutRule(rule))
	must(selected.PutRule(rule))
	must(selected.PutAgent(env.agent))
	reviewer := env.agent
	reviewer.ID, reviewer.Rules = "selected-review-role", []string{rule.ID}
	must(selected.PutAgent(reviewer))
	legacyReviewer := reviewer
	legacyReviewer.Rules = nil
	must(env.store.PutAgent(legacyReviewer))
	legacyOnly := rule
	legacyOnly.ID, legacyOnly.Name = "legacy-only-rule", "Legacy-only rule"
	must(env.store.PutRule(legacyOnly))
	legacyPrepare := env.agent
	legacyPrepare.Rules = []string{legacyOnly.ID}
	must(env.store.PutAgent(legacyPrepare))

	original := env.wf
	original.Nodes = []domain.WorkflowNode{
		{ID: "prepare", Type: "agent", AgentID: env.agent.ID, ExecutorID: "mock"},
		{ID: "review", Type: "agent", AgentID: reviewer.ID, ExecutorID: "mock"},
		{ID: "verify", Type: "agent", AgentID: env.agent.ID, ExecutorID: "mock"},
	}
	current := original
	current.Nodes = append([]domain.WorkflowNode(nil), original.Nodes...)
	current.Nodes[1].AgentID, current.Nodes[2].AgentID = env.agent.ID, reviewer.ID
	must(selected.PutWorkflow(current))
	executor, found := env.store.Executor("mock")
	if !found {
		t.Fatal("fixture executor missing")
	}
	sandbox, found := env.store.Sandbox(current.SandboxProfileID)
	if !found {
		t.Fatal("fixture sandbox missing")
	}
	must(selected.PutExecutor(executor))
	must(selected.PutSandbox(sandbox))
	worker := engine.NewWithExecutionRuntime(env.store, runtime.NewManager(t.TempDir()), selected.CatalogRepo, selected.CatalogRepo,
		engine.ExecutionConfiguration{Projects: selected.ProjectsRepo},
		engine.ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Admission: selected.RunsRepo, Artifacts: selected.RunsRepo, Timeline: selected.RunsRepo})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		must(worker.Drain(ctx))
	})
	d := &deps{repo: env.store, engine: worker}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo,
		Workflows: selected.CatalogRepo, Assets: selected.CatalogRepo}.configure(d)
	h := newEvolutionHandlers(d)
	now := time.Now().UTC()
	source := domain.Run{ID: "rule-replay-source", WorkflowID: original.ID, WorkflowSnapshot: original,
		Status: "failed", Input: "Review a change", CreatedAt: now, UpdatedAt: now,
		ExecutionContext: domain.TelemetryContext{ProjectID: project.ID},
		Nodes: map[string]*domain.NodeRun{
			"prepare": {NodeID: "prepare", Status: "succeeded", Output: "original preparation"},
			"review":  {NodeID: "review", Status: "failed"},
			"verify":  {NodeID: "verify", Status: "succeeded", Output: "needs revalidation"},
		}}
	must(selected.PutRun(source))
	regression := source
	regression.ID, regression.Status = "rule-replay-regression", "succeeded"
	regression.Nodes = map[string]*domain.NodeRun{
		"prepare": {NodeID: "prepare", Status: "succeeded"},
		"review":  {NodeID: "review", Status: "succeeded"},
		"verify":  {NodeID: "verify", Status: "succeeded"},
	}
	must(selected.PutRun(regression))
	must(env.store.PutEvoSample(domain.EvoSample{ProjectID: project.ID, RunID: regression.ID, CreatedAt: now}))
	p := domain.EvoProposal{ID: "selected-evolution-rule", ProjectID: project.ID, AssetKind: domain.EvoAssetRule, AssetID: rule.ID,
		Status: domain.EvoProposalValidating, ExpectedReplays: 1, CreatedBy: env.user.ID, CreatedAt: now, UpdatedAt: now}
	must(env.store.PutEvoProposal(p))
	asset, found := h.loadAsset(p.AssetKind, p.AssetID)
	if !found {
		t.Fatal("fixture asset missing")
	}
	finding := domain.EvoFinding{SampleRunIDs: []string{source.ID}}
	plans, err := h.planReplays(p, finding, asset)
	must(err)
	if len(plans) != 2 || plans[0].Run.ID != source.ID || plans[1].Run.ID != regression.ID {
		t.Fatalf("selected rule replay plans = %+v", plans)
	}
	oldAsset, found := h.loadAsset(domain.EvoAssetRule, legacyOnly.ID)
	if !found {
		t.Fatal("legacy fixture asset missing")
	}
	legacyPlans, err := h.planReplays(p, finding, oldAsset)
	must(err)
	if len(legacyPlans) != 1 || legacyPlans[0].Run.ID != source.ID {
		t.Fatalf("legacy-only rule attracted a regression sample: %+v", legacyPlans)
	}

	global := rule
	global.Global, global.WorkflowIDs = true, []string{current.ID}
	must(selected.PutRule(global))
	globalNodes := worker.EvolutionAssetNodes(current, project.ID, p.AssetKind, p.AssetID)
	if len(globalNodes) != 3 || !globalNodes["prepare"] || !globalNodes["review"] || !globalNodes["verify"] {
		t.Fatalf("selected workflow rule did not cover every agent node: %v", globalNodes)
	}
	must(selected.PutRule(rule))

	h.startReplay(p, plans[0], asset, domain.EvoAssetOverride{RuleContents: map[string]string{rule.ID: "Candidate rule"}}, env.user)
	replays := env.store.EvoReplays(p.ID)
	if len(replays) != 1 || replays[0].RunID == "" || !slices.Equal(replays[0].ReusedNodes, []string{"prepare"}) {
		t.Fatalf("replay reused a node now affected by the candidate: %+v", replays)
	}
	runID := replays[0].RunID
	deadline := time.Now().Add(8 * time.Second)
	var settled domain.Run
	for time.Now().Before(deadline) {
		settled, err = selected.ReadRunSnapshot(runID)
		must(err)
		if domain.TerminalRunStatus(settled.Status) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if settled.Status != "succeeded" || settled.Nodes["verify"].Output == "needs revalidation" {
		t.Fatalf("affected verify node was not executed: run status %q, node %+v", settled.Status, settled.Nodes["verify"])
	}
	pins, err := env.store.ReadRunAssetPins(runID)
	must(err)
	if !slices.ContainsFunc(pins, func(pin domain.RunAssetPin) bool {
		return pin.AssetKind == p.AssetKind && pin.AssetID == p.AssetID && pin.Hash == domain.ContentHash("Candidate rule")
	}) {
		t.Fatalf("the selected run did not use the candidate rule: %+v", pins)
	}

	reviewer.Rules = nil
	must(selected.PutAgent(reviewer))
	router := gin.New()
	registerEvolutionRoutes(router, h)
	path := "/api/evolution/proposals/" + p.ID + "/replays/" + replays[0].ID + "/compare"
	view := requestJSONAuthed[evoReplayCompare](t, router, env.user, http.MethodGet, path, nil, http.StatusOK)
	for _, node := range view.Nodes {
		if node.Shaped != (node.ID == "verify") || node.Reused != (node.ID == "prepare") {
			t.Fatalf("stored replay lost its original scope after a catalog edit: %+v", view.Nodes)
		}
	}
	if len(view.Nodes) != 3 {
		t.Fatalf("replay comparison omitted nodes: %+v", view.Nodes)
	}
	closed, found := env.store.EvoProposal(p.ID)
	if !found {
		t.Fatal("missing initial proposal")
	}
	closed.Status = domain.EvoProposalRejected
	must(env.store.PutEvoProposal(closed))
	p.ID = "selected-evolution-rule-detached"
	must(env.store.PutEvoProposal(p))
	h.startReplay(p, plans[0], asset, domain.EvoAssetOverride{RuleContents: map[string]string{rule.ID: "Candidate rule"}}, env.user)
	blocked := env.store.EvoReplays(p.ID)
	if len(blocked) != 1 || blocked[0].Outcome != domain.EvoOutcomeBlocked || blocked[0].RunID != "" ||
		!strings.Contains(blocked[0].Error, "候选资产已不适用于") {
		t.Fatalf("detached rule started an irrelevant replay: %+v", blocked)
	}
}
