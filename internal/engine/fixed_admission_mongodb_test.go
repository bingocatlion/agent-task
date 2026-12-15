// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoEngineFixedAdmissionStartsFIFOOnWorkerStartup(t *testing.T) {
	ctx, db := newMongoExecutionCatalogFixture(t)
	const (
		projectID  = "mongo-fixed-admit-project"
		runnerID   = "mongo-fixed-admit-runner"
		workflowID = "mongo-fixed-admit-flow"
		sandboxID  = "mongo-fixed-admit-sandbox"
		actorID    = 480
	)
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if err := projects.PutProject(domain.Project{ID: projectID, Name: "Fixed queue fixture", OwnerID: actorID}); err != nil {
		t.Fatal(err)
	}
	if err := runners.RegisterRunner(domain.Runner{ID: runnerID, Status: domain.RunnerStatusOnline, RunnerVersion: "99.0.0",
		SessionTokenHash: strings.Repeat("a", 64)}, false); err != nil {
		t.Fatal(err)
	}
	assets, err := executionmongo.OpenAssetsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if err := assets.PutSandbox(domain.SandboxProfile{ID: sandboxID, Name: "Fixture native", ProjectID: projectID, Driver: domain.SandboxDriverNative}); err != nil {
		t.Fatal(err)
	}
	workflows, err := executionmongo.OpenWorkflowsRepo(ctx, db, executionmongo.WorkflowLookups{Sandbox: assets.LookupWorkflowSandbox})
	if err != nil {
		t.Fatal(err)
	}
	const gate = "approve"
	if _, err := workflows.SaveWorkflow(domain.WorkflowDefinition{ID: workflowID, Name: "Fixed approval", ProjectID: projectID,
		SandboxProfileID: sandboxID, Nodes: []domain.WorkflowNode{{ID: gate, Name: "Approve", Type: "approval"}}}); err != nil {
		t.Fatal(err)
	}
	sql, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sql.Close)
	settings := executionmongo.FixedTargetSettings{PlatformRunnerIDs: []string{runnerID}, PlatformRunLimit: 1}
	config := ExecutionConfiguration{Projects: projects, Runners: runners}
	primary, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	build := func(id string, runs *executionmongo.RunsRepo, registry *executionmongo.EngineInstancesRepo, execute bool) *Engine {
		t.Helper()
		lifecycle, err := executionmongo.NewFixedTargetLifecycle(runs, settings)
		if err != nil {
			t.Fatal(err)
		}
		engine := NewWithExecutionRuntime(sql, runtime.NewManager(t.TempDir()), workflows, assets, config, ExecutionRuntimeStores{
			Lifecycle: lifecycle, Instances: registry, Timeline: runs, Artifacts: runs,
		})
		engine.ConfigureExecution(id, id, time.Minute, execute)
		return engine
	}
	instances, err := executionmongo.OpenEngineInstancesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	api := build("fixed-api", primary, instances, false)
	execution := domain.TelemetryContext{ProjectID: projectID, ResponsibleUserID: actorID,
		ExecutionRunnerID: runnerID, ExecutionMode: domain.ExecutionModeRunner, ExecutionPinned: true}
	dispatch := func(key string) domain.Run {
		t.Helper()
		run, err := api.StartDispatchedRun(ctx, workflowID, "fixture", nil, execution,
			runstore.Dispatch{ProjectID: projectID, DispatchKey: key, Fingerprint: strings.Repeat("b", 64)})
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	occupying, head, later := dispatch("occupying"), dispatch("older"), dispatch("later")
	if occupying.Status != "running" || head.Status != "queued" || later.Status != "queued" {
		t.Fatal("fixture failed to queue two fixed Runner dispatches")
	}
	occupying.Status = "succeeded"
	if err := primary.PutRun(occupying); err != nil {
		t.Fatal(err)
	}

	// The two worker engines use independent MongoDB connections, the normal
	// claim loop and real approval nodes. This graph never needs a sandbox.
	workers := make([]*Engine, 0, 2)
	claimCtx, stopClaims := context.WithCancel(ctx)
	t.Cleanup(stopClaims)
	for _, id := range []string{"fixed-worker-a", "fixed-worker-b"} {
		client, err := mongo.Connect(options.Client().ApplyURI(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := client.Disconnect(cleanup); err != nil {
				t.Error(err)
			}
		})
		workerDB := client.Database(db.Name())
		runs, err := executionmongo.OpenRunsRepo(ctx, workerDB)
		if err != nil {
			t.Fatal(err)
		}
		registry, err := executionmongo.OpenEngineInstancesRepo(ctx, workerDB)
		if err != nil {
			t.Fatal(err)
		}
		workers = append(workers, build(id, runs, registry, true))
	}
	for _, worker := range workers {
		worker.StartClaimLoop(claimCtx)
	}
	t.Cleanup(func() {
		stopClaims()
		for _, worker := range workers {
			drain, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = worker.Drain(drain)
			cancel()
		}
	})

	waitAtGate := func(id string) domain.Run {
		t.Helper()
		deadline := time.NewTimer(8 * time.Second)
		defer deadline.Stop()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			run, ok := primary.RunState(id)
			if ok && run.Status == "waiting" && run.Nodes[gate] != nil && run.Nodes[gate].Status == "waiting_approval" &&
				run.Generation > 0 && run.OwnerInstanceID == "" {
				return run
			}
			select {
			case <-deadline.C:
				t.Fatalf("worker did not claim and park %q on approval: status=%q generation=%d", id, run.Status, run.Generation)
			case <-ticker.C:
			}
		}
	}
	countEvent := func(run domain.Run, kind string) int {
		total := 0
		for _, event := range run.Events {
			if event.Type == kind {
				total++
			}
		}
		return total
	}
	started := waitAtGate(head.ID)
	if countEvent(started, "run.started") != 1 || countEvent(started, "node.started") != 1 || started.Nodes[gate].Attempt != 1 {
		t.Fatal("concurrent startup claimed the head more than once")
	}
	queued, _ := primary.RunState(later.ID)
	if queued.Status != "queued" || countEvent(queued, "run.started") != 0 {
		t.Fatal("second run advanced before the last held slot released")
	}
	if err := api.ApproveAs(head.ID, gate, "", actorID, "fixture-owner"); err != nil {
		t.Fatal(err)
	}
	workers[0].PromoteQueuedRunsAsync()
	next := waitAtGate(later.ID)
	if next.AdmissionState != "held" || countEvent(next, "run.started") != 1 {
		t.Fatal("held capacity or promotion ledger was inconsistent for successor")
	}
	finished, found := primary.RunState(head.ID)
	if !found || finished.Status != "succeeded" || finished.AdmissionState != "released" {
		t.Fatal("completion did not release the first slot")
	}
	for _, id := range []string{occupying.ID, head.ID, later.ID} {
		if _, found := sql.RunState(id); found {
			t.Fatalf("Mongo admission fell back to SQL for %q", id)
		}
	}
}
