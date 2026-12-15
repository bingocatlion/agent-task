// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"
)

func TestMongoEngineRuntimeFixedDispatchDecisionAndInstanceControl(t *testing.T) {
	ctx, db := newMongoExecutionCatalogFixture(t)
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	instances, err := executionmongo.OpenEngineInstancesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	assets, err := executionmongo.OpenAssetsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	workflows, err := executionmongo.OpenWorkflowsRepo(ctx, db, executionmongo.WorkflowLookups{
		Sandbox: assets.LookupWorkflowSandbox, AgentScopes: assets.ValidateWorkflowAgentScopes,
	})
	if err != nil {
		t.Fatal(err)
	}
	const (
		projectID    = "mongo-runtime-dispatch"
		runnerID     = "mongo-runtime-runner"
		sandboxID    = "mongo-runtime-sandbox"
		workflowID   = "mongo-runtime-workflow"
		workerID     = "mongo-runtime-worker"
		apiID        = "mongo-runtime-api"
		controlToken = "fixture-runtime-control-token"
		gateID       = "gate"
		userID       = 417
	)
	if err := projects.PutProject(domain.Project{ID: projectID, Name: "Runtime fixture", OwnerID: userID}); err != nil {
		t.Fatal(err)
	}
	if err := runners.RegisterRunner(domain.Runner{ID: runnerID, Status: domain.RunnerStatusOnline,
		RunnerVersion: "99.0.0", SessionTokenHash: strings.Repeat("a", 64)}, false); err != nil {
		t.Fatal(err)
	}
	if err := assets.PutSandbox(domain.SandboxProfile{ID: sandboxID, Name: "Fixture native", ProjectID: projectID, Driver: domain.SandboxDriverNative}); err != nil {
		t.Fatal(err)
	}
	if _, err := workflows.SaveWorkflow(domain.WorkflowDefinition{ID: workflowID, Name: "Fixture gate", ProjectID: projectID,
		SandboxProfileID: sandboxID, Nodes: []domain.WorkflowNode{{ID: gateID, Name: "Gate", Type: "approval"}}}); err != nil {
		t.Fatal(err)
	}
	lifecycle, err := executionmongo.NewFixedTargetLifecycle(runs, executionmongo.FixedTargetSettings{PlatformRunnerIDs: []string{runnerID}})
	if err != nil {
		t.Fatal(err)
	}

	// SQL supplies unrelated legacy engine domains, such as evolution
	// bookkeeping. Run state, dispatch keys, Runner registry and queue,
	// control routing, artifacts, and timeline all use this same MongoDB.
	sql, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sql.Close)
	config := ExecutionConfiguration{Projects: projects, Runners: runners}
	stores := ExecutionRuntimeStores{Lifecycle: lifecycle, Instances: instances, Timeline: runs, Artifacts: runs}
	api := NewWithExecutionRuntime(sql, nil, workflows, assets, config, stores)
	api.ConfigureExecution(apiID, "api-host", time.Minute, false)
	api.ConfigureControl(ControlConfig{Role: "api", Token: controlToken})
	worker := NewWithExecutionRuntime(sql, nil, workflows, assets, config, stores)
	worker.ConfigureExecution(workerID, "worker-host", time.Minute, false)

	execution := domain.TelemetryContext{ProjectID: projectID, ResponsibleUserID: userID,
		ExecutionRunnerID: runnerID, ExecutionMode: domain.ExecutionModeRunner, ExecutionPinned: true}
	dispatched := runstore.Dispatch{ProjectID: projectID, DispatchKey: "engine-fixture", Fingerprint: strings.Repeat("b", 64)}
	if _, err := api.StartWithRepositories(ctx, workflowID, "unkeyed", nil, execution); !errors.Is(err, runstore.ErrRunDispatchRequired) {
		t.Fatalf("Mongo lifecycle admitted unsupported unkeyed run: %v", err)
	}
	run, err := api.StartDispatchedRun(ctx, workflowID, "fixture input", nil, execution, dispatched)
	if err != nil || run.ID == "" || run.Revision <= 0 {
		t.Fatalf("real Engine keyed dispatch: run=%q error=%v", run.ID, err)
	}
	replay, err := api.StartDispatchedRun(ctx, workflowID, "fixture input", nil, execution, dispatched)
	if err != nil || replay.ID != run.ID || replay.Revision != run.Revision {
		t.Fatalf("Engine dispatch replay diverged: run=%q error=%v", replay.ID, err)
	}
	if _, found := sql.RunState(run.ID); found {
		t.Fatal("engine also persisted the selected run into SQLite")
	}
	if got, err := runs.RunForDispatch(projectID, dispatched.DispatchKey, dispatched.Fingerprint); err != nil || got.ID != run.ID {
		t.Fatalf("Mongo dispatch receipt: run=%q error=%v", got.ID, err)
	}

	// Set the same persisted state a scheduler parks at a human gate. No
	// Runner daemon is needed to execute a graph containing only this gate.
	waiting, ok := runs.RunState(run.ID)
	if !ok {
		t.Fatal("cannot park dispatched run at the gate")
	}
	waiting.Status = "waiting"
	waiting.Nodes[gateID].Status, waiting.Nodes[gateID].Attempt = "waiting_approval", 1
	if err := runs.PutRun(waiting); err != nil {
		t.Fatal(err)
	}
	expect := NodeExpectation{NodeID: gateID, Status: "waiting_approval", Attempt: 1}
	if err := api.ApproveAs(run.ID, gateID, "fixture approval", userID, "fixture-operator", expect); err != nil {
		t.Fatal(err)
	}
	approved, ok := runs.RunState(run.ID)
	gate := approved.Nodes[gateID]
	if !ok || approved.Status != "running" || gate == nil || gate.Status != "succeeded" ||
		gate.Approval == nil || gate.Approval.UserID != userID || approved.Revision <= waiting.Revision {
		t.Fatal("real Engine decision was not committed to MongoDB")
	}
	contents := make(map[string]string, len(approved.Artifacts))
	for _, artifact := range approved.Artifacts {
		contents[artifact.Name] = artifact.Content
	}
	if len(contents) != 2 || !strings.Contains(contents["decision"], "fixture approval") ||
		!strings.Contains(contents["human-context"], "fixture approval") {
		t.Fatalf("Mongo decision and human-context artifacts are incomplete: received %d names", len(contents))
	}
	if err := runs.PutRunAtRevision(waiting, waiting.Revision); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("Mongo accepted stale pre-decision revision: %v", err)
	}

	type controlReceipt struct {
		ID                    string
		authorized, persisted bool
	}
	receipts := make(chan controlReceipt, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/runs/{id}/interrupt", func(w http.ResponseWriter, r *http.Request) {
		persisted, found := runs.RunState(r.PathValue("id"))
		receipt := controlReceipt{ID: r.PathValue("id"), authorized: worker.ServiceTokenOK(r.Header.Get(controlTokenHeader)),
			persisted: found && persisted.PauseRequested}
		select {
		case receipts <- receipt:
		default:
		}
		worker.HandleRunInterrupt(w, r)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	worker.ConfigureControl(ControlConfig{Role: "worker", URL: server.URL, Token: controlToken})
	worker.heartbeatInstance()
	if !instances.HasLiveWorker() || instances.EngineInstanceControlURL(workerID) != server.URL {
		t.Fatal("worker Engine did not publish its MongoDB registry receipt")
	}
	if err := runs.TryAcquireRunLease(run.ID, workerID, approved.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := api.Pause(run.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case receipt := <-receipts:
		if receipt.ID != run.ID || !receipt.authorized || !receipt.persisted {
			t.Fatal("worker did not receive an authenticated wakeup after the Mongo pause commit")
		}
	case <-ctx.Done():
		t.Fatal("Mongo instance registry did not route control to the owning worker")
	}
	if state, found := runs.RunState(run.ID); !found || state.OwnerInstanceID != workerID || !state.PauseRequested {
		t.Fatal("API wakeup altered the owner or lost durable pause state")
	}
}
