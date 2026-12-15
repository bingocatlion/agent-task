// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"
)

func TestMongoProjectAutoRunnerEngineWaitsAndPreservesFrozenCheckout(t *testing.T) {
	ctx, db := newMongoExecutionCatalogFixture(t)
	stores, _, err := executionmongo.OpenExecutionStores(ctx, db, nil)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: "project-auto-engine-owner"})
	if err != nil {
		t.Fatal(err)
	}
	const (
		projectID  = "engine-auto-project"
		sandboxID  = "engine-auto-sandbox"
		repository = "engine-auto-repository"
		workflowID = "engine-auto-workflow"
		readyID    = "engine-auto-compatible"
		unsharedID = "engine-auto-unshared"
	)
	if err := stores.Projects.PutProject(domain.Project{ID: projectID, Name: "Auto Runner fixture", OwnerID: owner.ID}); err != nil {
		t.Fatal(err)
	}
	profile := domain.SandboxProfile{ID: sandboxID, ProjectID: projectID, Name: "Original native", Driver: domain.SandboxDriverNative}
	if err := stores.Assets.PutSandbox(profile); err != nil {
		t.Fatal(err)
	}
	repoActor := repositorystore.Actor{UserID: owner.ID}
	remote, err := stores.Repositories.SaveRepository(ctx, domain.Repository{
		ID: repository, ProjectID: projectID, Name: "Checkout source", CloneURL: "https://git.example.invalid/example.git", DefaultBranch: "main",
	}, domain.Repository{}, repoActor)
	if err != nil {
		t.Fatal(err)
	}
	const gate = "review"
	flow, err := stores.Workflows.SaveWorkflow(domain.WorkflowDefinition{ID: workflowID, ProjectID: projectID, Name: "Frozen approval",
		SandboxProfileID: sandboxID, Nodes: []domain.WorkflowNode{{ID: gate, Name: "Approval", Type: "approval"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	runtimes := []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}
	register := func(id, version, hash string, shared bool) {
		t.Helper()
		if err := stores.Runners.RegisterRunner(domain.Runner{ID: id, OwnerUserID: owner.ID, Name: id, OS: "linux",
			Status: domain.RunnerStatusOnline, RunnerVersion: version, NativeSandboxAvailable: true, Runtimes: runtimes,
			SessionTokenHash: strings.Repeat(hash, 64),
		}, false); err != nil {
			t.Fatal(err)
		}
		if shared {
			if err := stores.Runners.SetRunnerSharedProjects(id, owner.ID, []string{projectID}); err != nil {
				t.Fatal(err)
			}
		}
	}
	register(readyID, "99.0.0", "a", true)
	register("engine-auto-outdated", "0.13.2", "b", true)
	register(unsharedID, "99.0.0", "c", false)
	if err := stores.Runners.SetOwnedRunnerRunLimit(ctx, readyID, owner.ID, 1); err != nil {
		t.Fatal(err)
	}

	config := ExecutionConfiguration{Projects: stores.Projects, Accounts: stores.Accounts, Repositories: stores.Repositories,
		ProjectCredentials: stores.ProjectCredentials, Runners: stores.Runners}
	newEngine := func(instance string, execute bool) (*Engine, *executionmongo.FixedTargetLifecycle) {
		t.Helper()
		lifecycle, err := executionmongo.NewFixedTargetLifecycle(stores.Runs, executionmongo.FixedTargetSettings{})
		if err != nil {
			t.Fatal(err)
		}
		e, err := NewFixedRunnerRuntime(runtime.NewManager(t.TempDir()), stores.Workflows, stores.Assets, config,
			ExecutionRuntimeStores{Lifecycle: lifecycle, Instances: stores.Instances, Workspaces: stores.Runs, Timeline: stores.Runs, Artifacts: stores.Runs})
		if err != nil {
			t.Fatal(err)
		}
		e.ConfigureExecution(instance, instance, time.Minute, execute)
		if !e.ProjectAutoRunnerAvailable() {
			t.Fatal("the Mongo runtime did not expose keyed project auto admission")
		}
		return e, lifecycle
	}
	api, _ := newEngine("engine-auto-api", false)
	worker, lifecycle := newEngine("engine-auto-worker", true)
	dispatch := func(key string, ec domain.TelemetryContext) domain.Run {
		t.Helper()
		run, err := api.StartDispatchedRun(ctx, workflowID, "fixture input", []domain.RepositoryContext{{RepositoryID: repository}}, ec,
			runstore.Dispatch{ProjectID: projectID, DispatchKey: key, Fingerprint: strings.Repeat("e", 64)})
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	pinned := domain.TelemetryContext{ProjectID: projectID, ResponsibleUserID: owner.ID,
		ExecutionMode: domain.ExecutionModeRunner, ExecutionRunnerID: readyID, ExecutionPinned: true}
	occupied := dispatch("engine-auto-occupy", pinned)
	if occupied.Status != "running" {
		t.Fatalf("explicit dispatch did not occupy the selected Runner: %q", occupied.Status)
	}
	if err := stores.Runners.MarkRunnerOffline(readyID, time.Now()); err != nil {
		t.Fatal(err)
	}
	automatic := domain.TelemetryContext{ProjectID: projectID, ResponsibleUserID: owner.ID, ExecutionPool: domain.ExecutionPoolProjectAuto}
	const autoKey = "engine-auto-durable"
	queued := dispatch(autoKey, automatic)
	assertStillQueued := func() {
		t.Helper()
		worker.promoteQueuedRunsContext(ctx)
		run, found := stores.Runs.RunState(queued.ID)
		if !found || run.Status != "queued" || run.AdmissionState != "queued" || !unboundProjectAuto(run.ExecutionContext) || run.OwnerInstanceID != "" {
			t.Fatal("unbound project auto run escaped its durable queue")
		}
	}
	assertStillQueued()
	if slices.ContainsFunc(queued.Events, func(ev domain.RunEvent) bool { return ev.Type == "run.started" }) {
		t.Fatal("starting a keyed queue incorrectly marked its run as executing")
	}
	frozenRepositories := queued.RepositoryContexts()
	if len(frozenRepositories) != 1 || frozenRepositories[0].BaseBranch != "main" ||
		!strings.HasPrefix(frozenRepositories[0].WorkBranch, domain.DefaultWorkBranchPrefix+"mantis-") ||
		queued.WorkflowSnapshot.SandboxSnapshot == nil || queued.WorkflowSnapshot.SandboxSnapshot.Profile.Name != profile.Name {
		t.Fatal("the keyed queue did not freeze its checkout and sandbox")
	}
	renamed := profile
	renamed.Name = "Updated native"
	if err := stores.Assets.PutSandbox(renamed); err != nil {
		t.Fatal(err)
	}
	newRemote := remote
	newRemote.DefaultBranch = "release"
	if _, err := stores.Repositories.SaveRepository(ctx, newRemote, remote, repoActor); err != nil {
		t.Fatal(err)
	}
	flow.Name = "Updated workflow"
	if _, err := stores.Workflows.SaveWorkflow(flow); err != nil {
		t.Fatal(err)
	}
	replay := dispatch(autoKey, automatic)
	if replay.ID != queued.ID || !slices.Equal(replay.RepositoryContexts(), frozenRepositories) {
		t.Fatal("an exact keyed replay replaced the queued snapshot")
	}
	now := time.Now()
	if err := stores.Runners.RunnerHeartbeat(readyID, runtimes, "99.0.0", true, now, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	assertStillQueued()
	occupied.Status = "succeeded"
	if err := stores.Runs.PutRun(occupied); err != nil {
		t.Fatal(err)
	}
	worker.promoteQueuedRunsContext(ctx)
	bound, found := stores.Runs.RunState(queued.ID)
	if !found || bound.Status != "running" || bound.AdmissionState != "held" || !bound.ConcurrencyExempt ||
		!bound.ExecutionContext.ExecutionPinned || bound.ExecutionContext.ExecutionMode != domain.ExecutionModeRunner ||
		bound.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto || bound.ExecutionContext.ExecutionRunnerID != readyID ||
		bound.WorkflowSnapshot.Name != queued.WorkflowSnapshot.Name || bound.WorkflowSnapshot.SandboxSnapshot == nil ||
		bound.WorkflowSnapshot.SandboxSnapshot.Profile.Name != profile.Name || !slices.Equal(bound.RepositoryContexts(), frozenRepositories) {
		t.Fatal("promotion did not preserve the frozen checkout and bind the only eligible Runner")
	}
	// The initial reservation can be returned to the automatic queue while no
	// Worker has acquired a lease. The project grant on the next Runner still
	// has to be explicit.
	if err := stores.Runners.MarkRunnerOffline(readyID, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := lifecycle.TryAcquireRunLease(bound.ID, "engine-auto-offline-at-claim", bound.Generation, time.Minute); !errors.Is(err, runstore.ErrRunTargetUnavailable) {
		t.Fatalf("Worker could acquire a newly offline reservation: %v", err)
	}
	assertStillQueued()
	if err := stores.Runners.SetRunnerSharedProjects(unsharedID, owner.ID, []string{projectID}); err != nil {
		t.Fatal(err)
	}
	worker.promoteQueuedRunsContext(ctx)
	bound, found = stores.Runs.RunState(queued.ID)
	if !found || bound.ExecutionContext.ExecutionRunnerID != unsharedID || !bound.ExecutionContext.ExecutionPinned ||
		!bound.QueueEnteredAt.Equal(queued.QueueEnteredAt) || !slices.Equal(bound.RepositoryContexts(), frozenRepositories) {
		t.Fatal("first-claim recovery did not preserve ordering and the frozen checkout")
	}
	if err := lifecycle.TryAcquireRunLease(bound.ID, "engine-auto-first-owner", bound.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	held, _ := stores.Runs.RunState(bound.ID)
	if err := lifecycle.TryAcquireRunLease(bound.ID, "engine-auto-competing-owner", held.Generation, time.Minute); !errors.Is(err, runstore.ErrRunLeaseHeld) {
		t.Fatalf("another worker crossed the active project-auto execution lease: %v", err)
	}
	worker.promoteQueuedRunsContext(ctx)
	current, _ := stores.Runs.RunState(bound.ID)
	if current.OwnerInstanceID != "engine-auto-first-owner" || current.ExecutionContext.ExecutionRunnerID != unsharedID {
		t.Fatal("another promotion replaced the active lease or Runner")
	}
	if err := lifecycle.ReleaseRunLease(bound.ID, held.OwnerInstanceID, held.Generation); err != nil {
		t.Fatal(err)
	}
	claim, stop := context.WithCancel(ctx)
	worker.StartClaimLoop(claim)
	t.Cleanup(func() {
		stop()
		drain, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = worker.Drain(drain)
	})
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	settle, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	for {
		run, found := stores.Runs.RunState(bound.ID)
		if found && run.Status == "waiting" && run.Nodes[gate] != nil && run.Nodes[gate].Status == "waiting_approval" {
			break
		}
		select {
		case <-settle.Done():
			t.Fatalf("worker did not run the existing approval graph: status=%q", run.Status)
		case <-ticker.C:
		}
	}
}
