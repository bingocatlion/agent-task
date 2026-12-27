// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"
)

func TestScyllaExecutionWorkerSchedulesOriginalFamilyThroughApproval(t *testing.T) {
	_, session, keyspace := testScyllaCatalog(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	base, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, base, base.TargetVersion, err)
	reference := installTestWorkflowReferenceCatalog(t, ctx, session, keyspace)
	family, err := applyCatalog(ctx, session, keyspace, false, runFamilyCatalogSuffix)
	assertScyllaCatalogInstalled(t, family, reference.Version+1, err)
	children, err := applyCatalog(ctx, session, keyspace, false, runFamilyChildrenSuffix)
	assertScyllaCatalogInstalled(t, children, family.Version+1, err)
	handoff, err := applyCatalog(ctx, session, keyspace, false, runFamilyHandoffSuffix)
	assertScyllaCatalogInstalled(t, handoff, children.Version+1, err)
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	runs, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	other, err := OpenRunsRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	proposal, dispatch := familyHandoffProposal(t, ctx, session, keyspace, []domain.WorkflowNode{
		{ID: "call-child", Type: "sop", SOPWorkflowID: "family-handoff-child"},
		{ID: "verify", Type: "script", ScriptLanguage: "shell", Script: "printf verify"},
		{ID: "package", Type: "script", ScriptLanguage: "shell", Script: "printf package"},
	}, []domain.WorkflowEdge{
		{ID: "child-verify", Source: "call-child", Target: "verify", When: "success"},
		{ID: "verify-package", Source: "verify", Target: "package", When: "success"},
	})
	scope := proposal.ExecutionContext
	registry := openTestRunners(t, ctx, session, keyspace)
	otherRegistry := openTestRunners(t, ctx, peer, keyspace)
	now := time.Now().UTC()
	until := now.Add(time.Hour)
	runner := domain.Runner{ID: scope.ExecutionRunnerID, Name: "Family scheduler", OwnerUserID: scope.ResponsibleUserID,
		OS: "linux", RunnerVersion: domain.RunnerVersionBoundScriptChain, NativeSandboxAvailable: true,
		Status: domain.RunnerStatusOnline, LastSeenAt: &now, SessionTokenHash: strings.Repeat("a", 64), SessionExpiresAt: &until,
		Runtimes: []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}}
	if err := registry.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	if err := registry.SetRunnerSharedProjects(runner.ID, runner.OwnerUserID, []string{scope.ProjectID}); err != nil {
		t.Fatal(err)
	}
	workflows, err := OpenWorkflowsRepo(ctx, session, keyspace, workflowstore.Lookups{})
	if err != nil {
		t.Fatal(err)
	}
	definition := saveScyllaWorkflow(t, workflows, domain.WorkflowDefinition{ID: "family-handoff-child",
		Name: "Family child", ProjectID: scope.ProjectID, AutoSelectSandbox: true,
		Nodes: []domain.WorkflowNode{
			{ID: "shell", Type: "script", ScriptLanguage: "shell", Script: "printf child"},
			{ID: "review", Type: "approval", TaskPrompt: "Review the original family result"},
		},
		Edges: []domain.WorkflowEdge{{ID: "shell-review", Source: "shell", Target: "review", When: "success"}},
	})
	if _, err := workflows.PublishWorkflow(definition.ID); err != nil {
		t.Fatal(err)
	}
	admission, err := OpenFixedAdmissionCoordinator(ctx, session, keyspace, runs, registry)
	if err != nil {
		t.Fatal(err)
	}
	recovery, err := OpenFixedAdmissionCoordinator(ctx, peer, keyspace, other, otherRegistry)
	if err != nil {
		t.Fatal(err)
	}
	root, created, err := admission.Submit(ctx, proposal, dispatch)
	if err != nil || !created {
		t.Fatalf("ordinary fixed admission could not submit the family: %q, %t, %v", root.ID, created, err)
	}
	if changes, err := admission.PromoteNativeRunner(ctx, runner.ID); err != nil || len(changes.Promoted) != 0 {
		t.Fatalf("a Runner without family capability admitted the Run: %+v, %v", changes, err)
	}
	runner.SupportsFamilyTasks = true
	runner.SessionTokenHash = strings.Repeat("b", 64)
	if err := registry.RegisterRunner(runner, true); err != nil {
		t.Fatal(err)
	}
	if changes, err := recovery.PromoteNativeRunner(ctx, runner.ID); err != nil || len(changes.Promoted) != 1 || changes.Promoted[0] != root.ID {
		t.Fatalf("the native queue did not admit the original Run: %+v, %v", changes, err)
	}
	held, found, err := recovery.queue.ReadTicket(ctx, runner.ID, root.ID)
	if err != nil || !found || held.State != FixedAdmissionHeld {
		t.Fatalf("no original Held slot: %+v, %v", held, err)
	}
	claims, err := OpenFixedWorkerClaims(admission)
	if err != nil {
		t.Fatal(err)
	}
	guard := WorkerClaimGuard{RunID: held.RunID, OperationID: newFixedRunTestOp(t), Epoch: 1}
	first, err := claims.Claim(ctx, held, "original-worker", guard, 25*time.Second, time.Minute)
	if err != nil || !first.Live {
		t.Fatalf("regular Worker claim did not acquire the original slot: %+v, %v", first, err)
	}
	fence := FixedWorkerLeaseFence{FirstClaim: guard, WorkerID: first.WorkerID, Generation: first.Generation}
	lease, err := runs.ValidateCurrentFixedWorkerLease(ctx, fence)
	if err != nil {
		t.Fatal(err)
	}
	artifacts, err := OpenArtifactsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if err := admission.StartHeldRunFamily(ctx, held, lease, time.Minute, artifacts); err != nil {
		t.Fatal(err)
	}
	root, err = runs.ReadRunSnapshot(root.ID)
	if err != nil || root.Nodes["call-child"].Status != "running" || root.Nodes["call-child"].Attempt != 1 {
		t.Fatalf("handoff did not select the first SOP node: %q, %v", root.ID, err)
	}
	if err := recovery.StartHeldRunFamily(ctx, held, lease, time.Minute, artifacts); err != nil {
		t.Fatalf("cannot replay the source handoff across APIs: %v", err)
	}
	root, err = other.ReadRunSnapshot(root.ID)
	childID := runstore.NativeRunnerChildRunID(root.ID, "call-child", 1)
	if err != nil || root.Nodes["call-child"].ChildRunID != childID {
		t.Fatalf("same slot did not attach the canonical child: %q, %v", root.ID, err)
	}

	expireScyllaFamilyFixtureLease(t, ctx, runs.families, root.ID)
	const successor = "new-family-worker"
	reconcile := func() {
		t.Helper()
		if err := recovery.ReconcileHeldRunFamily(ctx, held, successor, time.Minute, artifacts); err != nil {
			t.Fatal(err)
		}
	}
	reconcile()
	reconcile()
	tasks, err := OpenRunnerTasksRepo(ctx, peer, keyspace, otherRegistry)
	if err != nil {
		t.Fatal(err)
	}
	offer, _, err := tasks.OfferFamilyTask(ctx, runner, 0)
	if err != nil || offer.RootID != root.ID || offer.Generation != first.Generation+1 {
		t.Fatalf("the successor did not stage the child shell in the original root: %+v, %v", offer, err)
	}
	request := runnertaskstore.FamilyClaim{FamilyOffer: offer, Operation: newFixedRunTestOp(t).String()}
	leased, err := tasks.ClaimFamilyTask(ctx, runner, request, 350*time.Millisecond)
	if err != nil || leased.LeaseUntil == nil || leased.RunID != childID || leased.NodeID != "shell" {
		t.Fatalf("the Runner could not pick up the staged child: %q, %v", leased.RunID, err)
	}
	select {
	case <-time.After(time.Until(*leased.LeaseUntil) + 80*time.Millisecond):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	reconcile()
	reconcile()
	next, _, err := tasks.OfferFamilyTask(ctx, runner, 0)
	if err != nil || next.RootID != root.ID || next.TaskID == offer.TaskID || next.Generation != offer.Generation {
		t.Fatalf("unstarted expired script did not receive a fresh attempt in the same slot: %+v, %v", next, err)
	}
	if err := tasks.StartFamilyTask(ctx, runner, request); !errors.Is(err, runnertaskstore.ErrLeaseLost) && !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("the prior Runner started after its attempt was replaced: %v", err)
	}
	current := runnertaskstore.FamilyClaim{FamilyOffer: next, Operation: newFixedRunTestOp(t).String()}
	leased, err = tasks.ClaimFamilyTask(ctx, runner, current, time.Minute)
	if err != nil || leased.RunID != childID || leased.NodeID != "shell" || leased.Invocation.WorkspaceRunID != root.ID {
		t.Fatalf("fresh attempt changed the root workspace or child: %+v, %v", leased, err)
	}
	if err := tasks.StartFamilyTask(ctx, runner, current); err != nil {
		t.Fatal(err)
	}
	if err := tasks.CompleteFamilyTask(ctx, runner, current, domain.RunnerTask{
		Status: domain.RunnerTaskSuccess, ExitCode: new(int), Result: "child",
		Outputs: &domain.RunnerTaskOutputs{WorkspaceIdentity: artifactDigest([]byte("family workspace"))},
	}); err != nil {
		t.Fatal(err)
	}
	reconcile()
	reconcile()
	reconcile()
	head, err := runs.families.readHead(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	child, err := runs.families.readGraph(ctx, head, childID)
	if err != nil || child.Status != "waiting" || child.Nodes["shell"].Status != "succeeded" ||
		child.Nodes["shell"].Attempt != 2 || child.Nodes["review"].Status != "waiting_approval" ||
		child.Nodes["review"].Attempt != 1 {
		t.Fatalf("original child did not reach its review after its original script completed: %+v, %v", child, err)
	}
	currentRoot, err := other.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	load, loadErr := recovery.queue.Load(ctx, runner.ID)
	if err != nil || loadErr != nil || currentRoot.ID != root.ID || currentRoot.Nodes["call-child"].ChildRunID != childID ||
		currentRoot.Nodes["verify"].Status != "pending" || currentRoot.Nodes["package"].Status != "pending" || load.OccupiedRuns != 1 {
		t.Fatalf("the family's original dispatch or slot changed: %q %+v, %v, %v", currentRoot.ID, load, err, loadErr)
	}
}
