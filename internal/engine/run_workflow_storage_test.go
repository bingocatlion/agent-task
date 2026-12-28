package engine

import (
	"context"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestRunControlsUseSelectedWorkflowCatalog(t *testing.T) {
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testRunControlsUseSelectedWorkflowCatalog(t, selected)
}

func TestMySQLRunControlsUseSelectedWorkflowCatalog(t *testing.T) {
	testRunControlsUseSelectedWorkflowCatalog(t, openMySQLExecutionAccountFixture(t))
}

func testRunControlsUseSelectedWorkflowCatalog(t *testing.T, selected *repo.Store) {
	primary, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(primary.Close)
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const projectID = "welcome"
	sandbox := domain.SandboxProfile{
		ID: "selected-control-native", Name: "Run controls fixture", ProjectID: projectID,
		Driver: domain.SandboxDriverNative, Shared: true,
	}
	for _, store := range []*repo.Store{primary, selected} {
		must(t, store.PutSandbox(sandbox))
	}
	graph := domain.WorkflowDefinition{
		ID: "run-control-catalog", Name: "Selected workflow", ProjectID: projectID,
		Version: 3, SandboxProfileID: sandbox.ID,
		Nodes: []domain.WorkflowNode{{ID: "work", Type: "script", Script: "exit 0", MaxAttempts: 5},
			{ID: "gate", Type: "approval", RejectTo: "work"}},
		Edges: []domain.WorkflowEdge{{Source: "work", Target: "gate"}},
	}
	shadow := graph
	shadow.Name = "Primary workflow"
	shadow.Nodes = []domain.WorkflowNode{{ID: "work", Type: "agent", AgentID: "primary-agent", MaxAttempts: 9}}
	must(t, primary.PutWorkflow(shadow))
	must(t, selected.PutWorkflow(graph))

	e := NewWithExecutionRuntime(primary, runtime.NewManager(t.TempDir()), selected.CatalogRepo, selected.CatalogRepo,
		ExecutionConfiguration{Projects: selected.ProjectsRepo},
		ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Instances: selected.EngineInstancesRepo, Admission: selected.RunsRepo})
	e.ConfigureExecution("selected-graph", "selected-graph-host", 30*time.Second, false)

	put := func(t *testing.T, id, status, work, gate string, snapshot domain.WorkflowDefinition) domain.Run {
		t.Helper()
		run := domain.Run{
			ID: id, WorkflowID: graph.ID, WorkflowSnapshot: snapshot, Status: status,
			ExecutionContext: domain.TelemetryContext{ProjectID: projectID, ExecutionMode: domain.ExecutionModeCloud},
			Nodes: map[string]*domain.NodeRun{
				"work": {NodeID: "work", Status: work, Attempt: 1},
				"gate": {NodeID: "gate", Status: gate, Attempt: 1},
			},
		}
		must(t, selected.PutRun(run))
		return run
	}
	read := func(t *testing.T, id string) domain.Run {
		t.Helper()
		state, ok := selected.RunState(id)
		if !ok {
			t.Fatalf("selected run %s is missing", id)
		}
		if _, ok := primary.RunState(id); ok {
			t.Fatalf("run %s was written to the primary store", id)
		}
		return state
	}

	t.Run("recovery_waits_for_selected_gate", func(t *testing.T) {
		e.ConfigureExecution("selected-graph", "selected-graph-host", 30*time.Second, true)
		defer e.ConfigureExecution("selected-graph", "selected-graph-host", 30*time.Second, false)
		run := put(t, "selected-control-recover", "running", "succeeded", "waiting_approval", domain.WorkflowDefinition{})
		acquired, err := e.acquireLease(run)
		must(t, err)
		e.execute(context.Background(), acquired.ID)
		got := read(t, run.ID)
		if got.Status != "waiting" || got.Nodes["gate"].Status != "waiting_approval" || got.OwnerInstanceID != "" {
			t.Fatalf("recovery lost selected approval or retained lease: status=%s gate=%s owner=%s", got.Status, got.Nodes["gate"].Status, got.OwnerInstanceID)
		}
	})
	t.Run("legacy_script_can_be_passed", func(t *testing.T) {
		run := put(t, "selected-control-pass", "failed", "failed", "pending", domain.WorkflowDefinition{})
		must(t, e.Pass(run.ID, "work", "verified manually"))
		got := read(t, run.ID)
		if got.Nodes["work"].Status != "succeeded" || got.Nodes["gate"].Status != "pending" || len(got.Artifacts) == 0 {
			t.Fatalf("pass did not advance only the selected script: status=%s work=%s gate=%s artifacts=%d", got.Status, got.Nodes["work"].Status, got.Nodes["gate"].Status, len(got.Artifacts))
		}
	})
	t.Run("legacy_gate_reject_resets_selected_descendants", func(t *testing.T) {
		run := put(t, "selected-control-reject", "waiting", "succeeded", "waiting_approval", domain.WorkflowDefinition{})
		must(t, e.Reject(run.ID, domain.RejectRequest{NodeID: "gate", Reason: "rework"}))
		got := read(t, run.ID)
		if got.Nodes["work"].Status != "pending" || got.Nodes["gate"].Status != "pending" || got.Nodes["work"].ReworkCount != 1 {
			t.Fatalf("reject did not rewind selected graph: work=%s gate=%s reworks=%d", got.Nodes["work"].Status, got.Nodes["gate"].Status, got.Nodes["work"].ReworkCount)
		}
	})
	t.Run("retry_overlays_only_selected_bindings", func(t *testing.T) {
		frozen := graph
		frozen.Version = 1
		frozen.Nodes = []domain.WorkflowNode{{ID: "work", Type: "script", Script: "exit 1", MaxAttempts: 1}, graph.Nodes[1]}
		run := put(t, "selected-control-retry", "failed", "failed", "pending", frozen)
		must(t, e.Retry(run.ID, "work", "", ""))
		got := read(t, run.ID)
		work := got.WorkflowSnapshot.Nodes[0]
		if work.AgentID != "" || work.Script != "exit 1" || work.MaxAttempts != 5 || got.Nodes["work"].Status != "pending" {
			t.Fatalf("retry used wrong bindings or replaced frozen code: work=%+v status=%s", work, got.Nodes["work"].Status)
		}
	})
	t.Run("legacy_retry_recovers_selected_dependencies", func(t *testing.T) {
		run := put(t, "selected-control-legacy-retry", "failed", "failed", "pending", domain.WorkflowDefinition{})
		if err := e.Retry(run.ID, "gate", "", ""); err == nil || !strings.Contains(err.Error(), "upstream") {
			t.Fatalf("legacy retry accepted a gate whose upstream failed: %v", err)
		}
		must(t, e.Retry(run.ID, "work", "", ""))
		got := read(t, run.ID)
		if got.WorkflowSnapshot.Name != graph.Name || got.Nodes["work"].Status != "pending" ||
			got.Nodes["gate"].Status != "pending" || got.WorkflowSnapshot.Nodes[0].MaxAttempts != 5 {
			t.Fatalf("legacy retry did not recover selected graph: workflow=%q work=%s gate=%s", got.WorkflowSnapshot.Name,
				got.Nodes["work"].Status, got.Nodes["gate"].Status)
		}
	})
	t.Run("refresh_preserves_frozen_sandbox_and_outcomes", func(t *testing.T) {
		frozen := graph
		frozen.Name, frozen.Version, frozen.SandboxProfileID = "Frozen workflow", 1, repo.GenericDockerSandboxID
		run := put(t, "selected-control-refresh", "waiting", "succeeded", "waiting_approval", frozen)
		must(t, e.RefreshRunSOP(run.ID))
		got := read(t, run.ID)
		if got.WorkflowSnapshot.Name != graph.Name || got.WorkflowSnapshot.SandboxProfileID != frozen.SandboxProfileID ||
			got.Nodes["work"].Status != "succeeded" || got.Nodes["gate"].Status != "waiting_approval" {
			t.Fatalf("refresh selected %q in %q and reset outcomes: work=%s gate=%s", got.WorkflowSnapshot.Name,
				got.WorkflowSnapshot.SandboxProfileID, got.Nodes["work"].Status, got.Nodes["gate"].Status)
		}
	})
	t.Run("frozen_script_survives_catalog_edit", func(t *testing.T) {
		frozen := graph
		frozen.Nodes = []domain.WorkflowNode{{ID: "work", Type: "agent", AgentID: "historic-agent"}, graph.Nodes[1]}
		run := put(t, "selected-control-frozen", "failed", "failed", "pending", frozen)
		if err := e.Pass(run.ID, "work", ""); err == nil || !strings.Contains(err.Error(), "only a failed script") {
			t.Fatalf("current script replaced frozen agent for manual pass: %v", err)
		}
	})
	t.Run("legacy_run_requires_matching_selected_definition", func(t *testing.T) {
		for _, scenario := range []string{"missing", "different_graph", "private_to_other_project"} {
			t.Run(scenario, func(t *testing.T) {
				e.ConfigureExecution("selected-graph", "selected-graph-host", 30*time.Second, true)
				defer e.ConfigureExecution("selected-graph", "selected-graph-host", 30*time.Second, false)
				run := put(t, "selected-control-"+scenario, "running", "succeeded", "pending", domain.WorkflowDefinition{})
				run.WorkflowID = graph.ID + "-" + scenario
				shadow.ID = run.WorkflowID
				must(t, primary.PutWorkflow(shadow))
				if scenario != "missing" {
					current := graph
					current.ID = run.WorkflowID
					if scenario == "different_graph" {
						current.Nodes, current.Edges = current.Nodes[:1], nil
					} else {
						current.ProjectID = "private-foreign-project"
					}
					must(t, selected.PutWorkflow(current))
				}
				must(t, selected.PutRun(run))
				acquired, err := e.acquireLease(run)
				must(t, err)
				e.execute(context.Background(), acquired.ID)
				got := read(t, run.ID)
				if got.Status != "failed" || got.Nodes["gate"].Status != "pending" || got.OwnerInstanceID != "" {
					t.Fatalf("incompatible definition advanced run or retained lease: status=%s gate=%s owner=%s",
						got.Status, got.Nodes["gate"].Status, got.OwnerInstanceID)
				}
			})
		}
	})
}
