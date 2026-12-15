// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"
)

func TestMongoEngineWorkspaceBindsAndFencesWorkerTakeover(t *testing.T) {
	ctx, db := newMongoExecutionCatalogFixture(t)
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := executionmongo.OpenRunsRepo(ctx, db)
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
	workflows, err := executionmongo.OpenWorkflowsRepo(ctx, db, executionmongo.WorkflowLookups{Sandbox: assets.LookupWorkflowSandbox})
	if err != nil {
		t.Fatal(err)
	}
	const project, runnerID, workflowID = "workspace-engine-project", "workspace-engine-runner", "workspace-engine-workflow"
	const owner = 401
	if err := projects.PutProject(domain.Project{ID: project, Name: "Workspace project", OwnerID: owner}); err != nil {
		t.Fatal(err)
	}
	if err := runners.RegisterRunner(domain.Runner{
		ID: runnerID, RunnerVersion: "99.0.0", Status: domain.RunnerStatusOnline, SessionTokenHash: strings.Repeat("a", 64),
	}, false); err != nil {
		t.Fatal(err)
	}
	profile := domain.SandboxProfile{ID: "workspace-engine-native", Name: "Workspace fixture", ProjectID: project, Driver: domain.SandboxDriverNative}
	if err := assets.PutSandbox(profile); err != nil {
		t.Fatal(err)
	}
	if _, err := workflows.SaveWorkflow(domain.WorkflowDefinition{ID: workflowID, Name: "Workspace fixture", ProjectID: project,
		SandboxProfileID: profile.ID, Nodes: []domain.WorkflowNode{{ID: "gate", Name: "Gate", Type: "approval"}},
	}); err != nil {
		t.Fatal(err)
	}
	lifecycle, err := executionmongo.NewFixedTargetLifecycle(runs, executionmongo.FixedTargetSettings{PlatformRunnerIDs: []string{runnerID}})
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(legacy.Close)
	// Worker wiring discovers the workspace backend from the authoritative
	// Mongo lifecycle even when the explicit workspace option is omitted.
	stores := ExecutionRuntimeStores{Lifecycle: lifecycle, Artifacts: runs, Timeline: runs}
	config := ExecutionConfiguration{Projects: projects, Runners: runners}
	manager := runtime.NewManager(t.TempDir())
	worker := NewWithExecutionRuntime(legacy, manager, workflows, assets, config, stores)
	const sharedHost, oldWorker, newWorker = "test-workspace-host", "test-workspace-worker-a", "test-workspace-worker-b"
	worker.ConfigureExecution(oldWorker, sharedHost, time.Minute, false)
	execution := domain.TelemetryContext{
		ProjectID: project, ResponsibleUserID: owner, ExecutionMode: domain.ExecutionModeRunner,
		ExecutionRunnerID: runnerID, ExecutionPinned: true,
	}
	dispatch := runstore.Dispatch{ProjectID: project, DispatchKey: "workspace-worker", Fingerprint: strings.Repeat("b", 64)}
	started, err := worker.StartDispatchedRun(ctx, workflowID, "workspace integration fixture", nil, execution, dispatch)
	if err != nil {
		t.Fatal(err)
	}
	worker.ConfigureExecution(oldWorker, sharedHost, time.Minute, true)
	owned, err := worker.acquireLease(started)
	if err != nil {
		t.Fatal(err)
	}
	env, first, err := worker.acquireRunEnvironment(ctx, owned, profile, runtime.SandboxRequirements{})
	if err != nil || !first || env == nil {
		t.Fatalf("engine did not bind the MongoDB run's initial workspace: %v", err)
	}
	t.Cleanup(func() { _ = worker.releaseRunEnvironment(started.ID, false) })
	path := filepath.Join(env.Workspace(), "progress.txt")
	if err := os.WriteFile(path, []byte("work retained across worker lease"), 0o600); err != nil {
		t.Fatal(err)
	}
	if persisted, ok := runs.RunState(started.ID); !ok || persisted.WorkspaceHost != sharedHost || persisted.WorkspaceRoot != manager.Root() ||
		persisted.OwnerInstanceID != oldWorker || persisted.Generation != owned.Generation {
		t.Fatal("engine binding did not reach MongoDB with the correct worker generation")
	}
	if _, ok := legacy.RunState(started.ID); ok {
		t.Fatal("the selected Engine lifecycle wrote this run to SQLite")
	}
	workspaceToken, err := worker.BeginConversationWorkspaceUse(started.ID)
	if err != nil || workspaceToken == "" {
		t.Fatalf("engine could not open a MongoDB checkpoint lease: %v", err)
	}
	if err := worker.releaseRunEnvironment(started.ID, false); err != nil {
		t.Fatal(err)
	}
	if err := lifecycle.ReleaseRunLease(started.ID, oldWorker, owned.Generation); err != nil {
		t.Fatal(err)
	}

	replacement := NewWithExecutionRuntime(legacy, manager, workflows, assets, config, stores)
	replacement.ConfigureExecution(newWorker, sharedHost, time.Minute, true)
	t.Cleanup(func() { _ = replacement.releaseRunEnvironment(started.ID, false) })
	next, err := replacement.acquireLease(owned)
	if err != nil || next.Generation != owned.Generation+1 {
		t.Fatalf("replacement worker could not claim the next generation: %v", err)
	}
	reopened, first, err := replacement.acquireRunEnvironment(ctx, next, profile, runtime.SandboxRequirements{})
	if err != nil || first || reopened == nil || reopened.Workspace() != env.Workspace() {
		t.Fatalf("replacement worker did not reuse the bound host workspace: %v", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "work retained across worker lease" {
		t.Fatalf("worker takeover changed checkout data: %v", err)
	}
	if _, _, err := worker.acquireRunEnvironment(ctx, owned, profile, runtime.SandboxRequirements{}); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("stale worker could reopen the successor's workspace: %v", err)
	}
	if err := runs.RestoreCheckpointWorkspaceBinding(started.ID, workspaceToken, "obsolete-host", "/obsolete-checkout", time.Now()); !errors.Is(err, runstore.ErrWorkspaceInUse) {
		t.Fatalf("old generation's checkpoint lease moved the successor's workspace: %v", err)
	}
	newToken, err := replacement.BeginConversationWorkspaceUse(started.ID)
	if err != nil || newToken == "" || newToken == workspaceToken {
		t.Fatalf("the obsolete checkpoint lease blocked the successor: %v", err)
	}
	if err := runs.FinishWorkspaceUse(started.ID, newToken, time.Now(), nil, ""); err != nil {
		t.Fatal(err)
	}
}
