package engine

import (
	"context"
	"maps"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestStartEvolutionReplayUsesSelectedWorkflowAndAssets(t *testing.T) {
	primary, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(primary.Close)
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
	const projectID = "welcome"
	role := domain.AgentDefinition{ID: "selected-replay-role", Name: "Selected role", ProjectID: projectID, ExecutorID: "mock",
		Prompt: "Selected replay prompt", Rules: []string{"selected-replay-rule", "foreign-replay-rule"}}
	wf := domain.WorkflowDefinition{ID: "selected-replay", Name: "Selected workflow", ProjectID: projectID, SandboxProfileID: repo.TestNativeSandboxID,
		Nodes: []domain.WorkflowNode{{ID: "work", Type: "agent", AgentID: role.ID, ExecutorID: "mock"}},
	}
	primaryWorkflow := wf
	primaryWorkflow.Name = "Unrelated primary workflow"
	primaryWorkflow.Nodes = []domain.WorkflowNode{{ID: "script", Type: "script", Script: "exit 0"}}
	must(primary.PutWorkflow(primaryWorkflow))
	must(selected.PutWorkflow(wf))
	shadowRole := role
	shadowRole.Prompt = "Primary shadow prompt"
	must(primary.PutAgent(shadowRole))
	directRule := domain.RuleDefinition{ID: "selected-replay-rule", ProjectID: projectID, Name: "Role rule", Content: "Selected role rule"}
	globalRule := domain.RuleDefinition{ID: "selected-replay-global", ProjectID: projectID, Name: "Global rule",
		Content: "Selected global rule", Global: true, WorkflowIDs: []string{wf.ID}}
	for _, rule := range []domain.RuleDefinition{directRule, globalRule} {
		must(selected.PutRule(rule))
		shadow := rule
		shadow.Content = "Primary shadow rule"
		must(primary.PutRule(shadow))
	}
	must(selected.PutRule(domain.RuleDefinition{ID: "foreign-replay-rule", ProjectID: "other-project",
		Name: "Foreign rule", Content: "The selected project cannot read this rule"}))
	must(primary.PutRule(domain.RuleDefinition{ID: "primary-only-replay-global", ProjectID: projectID,
		Name: "Primary-only global", Content: "The selected catalog has no such rule", Global: true, WorkflowIDs: []string{wf.ID}}))
	must(selected.PutAgent(role))
	e := NewWithExecutionRuntime(primary, runtime.NewManager(t.TempDir()), selected.CatalogRepo, selected.CatalogRepo,
		ExecutionConfiguration{Projects: selected.ProjectsRepo},
		ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Admission: selected.RunsRepo})
	e.ConfigureExecution("", "", 0, false)
	source := domain.Run{WorkflowID: wf.ID, Input: "replay input", ExecutionContext: domain.TelemetryContext{ProjectID: projectID}}
	must(e.ValidateEvolutionReplay(source))
	started, _, err := e.StartEvolutionReplay(source, nil, source.ExecutionContext, nil)
	must(err)
	stored, ok := selected.RunState(started.ID)
	if !ok || stored.WorkflowSnapshot.Name != wf.Name || stored.Nodes["work"] == nil || !stored.ExecutionContext.IsEvolutionReplay() {
		t.Fatalf("selected replay snapshot = %+v", stored)
	}
	if _, ok := primary.RunState(started.ID); ok {
		t.Fatal("replay was written to the primary store")
	}
	pins, err := primary.ReadRunAssetPins(started.ID)
	must(err)
	got := make(map[string]string, len(pins))
	for _, pin := range pins {
		got[pin.AssetKind+":"+pin.AssetID] = pin.Hash
	}
	want := map[string]string{
		domain.EvoAssetAgent + ":" + role.ID:      domain.ContentHash(role.Prompt),
		domain.EvoAssetRule + ":" + directRule.ID: domain.ContentHash(directRule.Content),
		domain.EvoAssetRule + ":" + globalRule.ID: domain.ContentHash(globalRule.Content),
	}
	if len(pins) != len(want) || !maps.Equal(got, want) {
		t.Fatalf("recorded role and rule bodies from the wrong catalog: got %v, want %v", got, want)
	}
	if _, _, err := e.StartEvolutionReplay(source, nil, domain.TelemetryContext{ProjectID: "another-project"}, nil); err == nil || !strings.Contains(err.Error(), "不属于当前项目") {
		t.Fatalf("private workflow replay in another project: %v", err)
	}
	role.Hooks = []domain.AgentHook{{ID: "stop", Name: "Stop", Event: "Stop", Language: "shell", Script: "exit 0"}}
	must(selected.PutAgent(role))
	if _, _, err := e.StartEvolutionReplay(source, nil, source.ExecutionContext, nil); err == nil || !strings.Contains(err.Error(), "生命周期脚本") {
		t.Fatalf("selected role with hook was accepted: %v", err)
	}
}

func evoReplayTestWorkflow() domain.WorkflowDefinition {
	return domain.WorkflowDefinition{
		ID: "evo-replay", Name: "evo replay", SandboxProfileID: repo.TestNativeSandboxID,
		Nodes: []domain.WorkflowNode{
			{ID: "clarify", Name: "需求定型", Type: "agent", AgentID: "developer", ExecutorID: "mock", MaxAttempts: 1,
				ArtifactOutputs: []domain.ArtifactContract{{Name: "clarify", Path: "requirement.md", MediaType: "text/markdown", Required: true}}},
			{ID: "accept", Name: "验收", Type: "approval"},
			{ID: "review", Name: "独立评审", Type: "agent", AgentID: "developer", ExecutorID: "mock", MaxAttempts: 1},
		},
		Edges: []domain.WorkflowEdge{{ID: "e1", Source: "clarify", Target: "accept", When: "success"}, {ID: "e2", Source: "accept", Target: "review", When: "success"}},
	}
}

func TestStartEvolutionReplayReusesUpstreamNodes(t *testing.T) {
	t.Parallel()
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	developer, _ := s.Agent("developer")
	developer.ExecutorID, developer.Prompt = "mock", "{{input}}"
	if err := s.PutAgent(developer); err != nil {
		t.Fatal(err)
	}
	wf := evoReplayTestWorkflow()
	if err := s.PutWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	source := domain.Run{
		ID: "evo-src", WorkflowID: wf.ID, WorkflowSnapshot: wf, Status: "succeeded", Input: "做一个个人主页",
		ExecutionContext: domain.TelemetryContext{ProjectID: "welcome"},
		Nodes: map[string]*domain.NodeRun{
			"clarify": {NodeID: "clarify", Status: "succeeded", Attempt: 1, Output: "需求已定型", Usage: domain.TokenUsage{TotalTokens: 900}},
			"accept":  {NodeID: "accept", Status: "succeeded", Attempt: 1},
			"review":  {NodeID: "review", Status: "succeeded", Attempt: 1, Output: "评审通过"},
		},
		Artifacts: []domain.Artifact{
			newArtifact("evo-src", "clarify", 1, "clarify", "requirement.md", "text/markdown", []byte("# 需求\n\n关键路径：访问主页、点击拨号")),
			newArtifact("evo-src", "review", 1, "review", "review.md", "text/markdown", []byte("PASS")),
		},
		CreatedAt: now, UpdatedAt: now,
	}
	if err := s.PutRun(source); err != nil {
		t.Fatal(err)
	}
	e := New(s, runtime.NewManager(filepath.Join(t.TempDir(), "workspaces")))
	exec := domain.TelemetryContext{ProjectID: "welcome", Purpose: domain.RunPurposeEvolutionReplay, EvolutionReplayID: "evr-test"}
	run, reused, err := e.StartEvolutionReplay(source, nil, exec, map[string]bool{"review": true})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(reused, ",") != "accept,clarify" {
		t.Fatalf("reused = %v, want accept and clarify", reused)
	}
	waitFor(t, s, run.ID, "succeeded")
	got, _ := s.RunState(run.ID)
	clarify := got.Nodes["clarify"]
	if clarify.Status != "succeeded" || !strings.Contains(clarify.Activity, "沿用原运行 evo-src") || clarify.Usage.TotalTokens != 0 || clarify.Output != "需求已定型" {
		t.Fatalf("clarify should be taken over from the source run: %+v", clarify)
	}
	if got.Nodes["accept"].Status != "succeeded" {
		t.Fatalf("approval node should not wait: %+v", got.Nodes["accept"])
	}
	review := got.Nodes["review"]
	if review.Status != "succeeded" || !strings.Contains(review.Output, "inputs/clarify") {
		t.Fatalf("review should run with the reused requirement mounted: %+v", review)
	}
	copied := 0
	for _, a := range got.Artifacts {
		if a.NodeID == "clarify" && a.Path == "requirement.md" {
			copied++
			if a.RunID != run.ID || !strings.Contains(a.Content, "点击拨号") {
				t.Fatalf("reused artifact should be copied onto the replay run: %+v", a)
			}
		}
		if a.NodeID == "review" && a.Content == "PASS" {
			t.Fatal("the start node's own source output must not be reused")
		}
	}
	if copied != 1 {
		t.Fatalf("requirement.md copies = %d", copied)
	}
	reusedEvent := false
	for _, ev := range got.Events {
		if ev.Type == "evolution.replay.reused" && strings.Contains(ev.Message, "需求定型") {
			reusedEvent = true
		}
	}
	if !reusedEvent {
		t.Fatal("replay should record which nodes it reused")
	}
}

func TestReplayReusableNodes(t *testing.T) {
	wf := evoReplayTestWorkflow()
	source := domain.Run{Nodes: map[string]*domain.NodeRun{
		"clarify": {Status: "succeeded"}, "accept": {Status: "succeeded"}, "review": {Status: "failed"},
	}}
	if got := replayReusableNodes(wf, source, map[string]bool{"clarify": true}, false); got != nil {
		t.Fatalf("starting at the first node is a full replay: %v", got)
	}
	if got := replayReusableNodes(wf, source, map[string]bool{"missing": true}, false); got != nil {
		t.Fatalf("unknown start nodes fall back to a full replay: %v", got)
	}
	if got := replayReusableNodes(wf, source, map[string]bool{"accept": true}, false); len(got) != 1 || !got["clarify"] {
		t.Fatalf("only nodes before the start are reused: %v", got)
	}
	source.Nodes["accept"].Status = "waiting_approval"
	if got := replayReusableNodes(wf, source, map[string]bool{"review": true}, false); len(got) != 1 || !got["clarify"] {
		t.Fatalf("a node that did not succeed in the source must run again: %v", got)
	}
	source.Artifacts = []domain.Artifact{{NodeID: "clarify", Name: "repository-patch", Content: "diff --git a/x b/x"}}
	if got := replayReusableNodes(wf, source, map[string]bool{"review": true}, true); got != nil {
		t.Fatalf("a skipped node that changed repository code forces a full replay: %v", got)
	}
	if got := replayReusableNodes(wf, source, map[string]bool{"review": true}, false); len(got) != 1 {
		t.Fatalf("without repositories the workspace patch is restored from artifacts: %v", got)
	}
}

func TestRejectedEvolutionReplayReleasesAcquiredLease(t *testing.T) {
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	e := New(store, runtime.NewManager(t.TempDir()))
	e.ConfigureExecution("replay-owner", "replay-host", time.Minute, true)
	role := domain.AgentDefinition{ID: "replay-lease-role", Name: "Replay role", ProjectID: "welcome", ExecutorID: "mock"}
	node := domain.WorkflowNode{ID: "work", Name: "Work", Type: "agent", AgentID: role.ID, ExecutorID: "mock"}
	workflow := domain.WorkflowDefinition{ID: "replay-lease-workflow", Name: "Replay workflow", ProjectID: "welcome",
		SandboxProfileID: repo.TestNativeSandboxID, Nodes: []domain.WorkflowNode{node}}
	if err := store.PutAgent(role); err != nil {
		t.Fatal(err)
	}
	if err := store.PutWorkflow(workflow); err != nil {
		t.Fatal(err)
	}
	// Older replay checkpoints did not store a sealed role catalog. The
	// worker must recheck the current catalog before resuming them.
	run := domain.Run{ID: "replay-lease-run", WorkflowID: workflow.ID, WorkflowSnapshot: workflow, Status: "running",
		ExecutionContext: domain.TelemetryContext{ProjectID: workflow.ProjectID, Purpose: domain.RunPurposeEvolutionReplay},
		Nodes:            map[string]*domain.NodeRun{node.ID: {NodeID: node.ID, Status: "pending"}}}
	if err := e.ValidateEvolutionReplay(run); err != nil {
		t.Fatalf("initial replay was not eligible: %v", err)
	}
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	owned, err := e.acquireLease(run)
	if err != nil || !e.ownsRun(owned) {
		t.Fatalf("worker could not acquire replay: %+v, %v", owned, err)
	}
	role.Hooks = []domain.AgentHook{{ID: "late-hook", Name: "Late hook", Event: "Stop", Language: "shell", Script: "exit 0"}}
	if err := store.PutAgent(role); err != nil {
		t.Fatal(err)
	}
	e.execute(context.Background(), run.ID)
	settled, ok := store.RunState(run.ID)
	if !ok || settled.Status != "failed" || settled.Generation != owned.Generation ||
		settled.Nodes[node.ID] == nil || settled.Nodes[node.ID].Attempt != 0 {
		t.Fatalf("unsafe replay must fail before the first node attempt: %+v", settled)
	}
	if settled.OwnerInstanceID != "" || !settled.LeaseUntil.IsZero() {
		t.Fatalf("validation failure retained replay lease: owner=%q until=%s", settled.OwnerInstanceID, settled.LeaseUntil)
	}
}
