// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionWorkerSchedulesOriginalFamilyThroughApproval(t *testing.T) {
	exerciseScyllaFamilyLifecycle(t, "approve")
}

func TestScyllaExecutionWorkerAutomaticallyPlacesOriginalFamily(t *testing.T) {
	exerciseScyllaFamilyLifecycle(t, "automatic")
}

func TestScyllaExecutionWorkerSettlesRejectedFamilyGate(t *testing.T) {
	exerciseScyllaFamilyLifecycle(t, "reject")
}

func TestScyllaExecutionWorkerCancelsOriginalFamily(t *testing.T) {
	for _, scenario := range []string{"cancel-active", "cancel-before-workspace", "cancel-approval"} {
		t.Run(scenario, func(t *testing.T) {
			exerciseScyllaFamilyLifecycle(t, scenario)
		})
	}
}

func TestScyllaExecutionWorkerSettlesFirstFailedFamilyScript(t *testing.T) {
	for _, scenario := range []string{"first-failure", "first-failure-legacy"} {
		t.Run(scenario, func(t *testing.T) {
			exerciseScyllaFamilyLifecycle(t, scenario)
		})
	}
}

func exerciseScyllaFamilyLifecycle(t *testing.T, scenario string) {
	t.Helper()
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
	automatic := scenario == "automatic"
	if automatic {
		proposal = clearProjectAutoRunner(proposal)
		proposal.Status = "queued"
		proposal.ExecutionContext.ExecutionPool = domain.ExecutionPoolProjectAuto
	}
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
		t.Fatalf("admission could not submit the family: %q, %t, %v", root.ID, created, err)
	}
	if changes, err := admission.PromoteNativeRunner(ctx, runner.ID); err != nil || len(changes.Promoted) != 0 {
		t.Fatalf("a Runner without family capability admitted the Run: %+v, %v", changes, err)
	}
	if automatic {
		queued, err := runs.ReadRunSnapshot(root.ID)
		if err != nil || queued.Status != "queued" || queued.ExecutionContext.ExecutionRunnerID != "" {
			t.Fatalf("a legacy Runner took the automatic family: %q, %v", queued.ExecutionContext.ExecutionRunnerID, err)
		}
		runner.ID = "family-auto-capable-runner"
	}
	runner.SupportsFamilyTasks = true
	runner.SessionTokenHash = strings.Repeat("b", 64)
	if err := registry.RegisterRunner(runner, !automatic); err != nil {
		t.Fatal(err)
	}
	if automatic {
		if err := registry.SetRunnerSharedProjects(runner.ID, runner.OwnerUserID, []string{scope.ProjectID}); err != nil {
			t.Fatal(err)
		}
	}
	if changes, err := recovery.PromoteNativeRunner(ctx, runner.ID); err != nil ||
		!automatic && (len(changes.Promoted) != 1 || changes.Promoted[0] != root.ID) {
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
	if automatic {
		op := admissionOperation(held.RunID, held.Epoch, "run-family-handoff")
		if _, err := runs.BeginRunFamilyHandoff(ctx, fence, op); err != nil {
			t.Fatal(err)
		}
		// Replay across the interrupted handoff and retire the automatic
		// projection while only the source command proves ownership.
		observed, fresh, err := recovery.Submit(ctx, proposal, dispatch)
		if err != nil || fresh || observed.ID != root.ID || !observed.QueueEnteredAt.Equal(root.QueueEnteredAt) ||
			observed.ExecutionContext.ExecutionRunnerID != runner.ID || observed.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto {
			t.Fatalf("automatic replay changed the original family assignment: %q, %t, %v", observed.ID, fresh, err)
		}
		candidate := projectAutoCandidate{runID: root.ID, projectID: dispatch.ProjectID, dispatchKey: dispatch.DispatchKey, queuedNS: root.QueueEnteredAt.UnixNano()}
		if _, live, err := other.readProjectAutoCandidate(ctx, candidate); err != nil || live {
			t.Fatalf("a transferred family still blocked its automatic queue: %t, %v", live, err)
		}
		if next, err := other.projectAutoHead(ctx, dispatch.ProjectID); err != nil || next.run.ID != "" {
			t.Fatalf("project queue still projected the transferred Run: %q, %v", next.run.ID, err)
		}
		if _, err := other.families.readHead(ctx, root.ID); !errors.Is(err, gocql.ErrNotFound) {
			t.Fatalf("replay unexpectedly installed the missing family head: %v", err)
		}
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
		if err := recovery.ReconcileHeldRunFamily(ctx, held, successor, time.Minute, artifacts, nil); err != nil {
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
	firstLease := 350 * time.Millisecond
	if scenario == "cancel-before-workspace" {
		firstLease = time.Minute
	}
	leased, err := tasks.ClaimFamilyTask(ctx, runner, request, firstLease)
	if err != nil || leased.LeaseUntil == nil || leased.RunID != childID || leased.NodeID != "shell" {
		t.Fatalf("the Runner could not pick up the staged child: %q, %v", leased.RunID, err)
	}
	if scenario == "cancel-before-workspace" {
		verifyScyllaFamilyTaskCancellation(t, ctx, recovery, tasks, artifacts, held, runner, request, scope.ProjectID, dispatch, false)
		return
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
	if scenario == "cancel-active" {
		verifyScyllaFamilyTaskCancellation(t, ctx, recovery, tasks, artifacts, held, runner, current, scope.ProjectID, dispatch, true)
		return
	}
	if scenario == "first-failure" || scenario == "first-failure-legacy" {
		const output, failure = "script output before failure", "first child script exited with status 23"
		identity := artifactDigest([]byte("family workspace"))
		exitCode := 23
		outcome := domain.RunnerTask{Status: domain.RunnerTaskFailed, ExitCode: &exitCode, Result: output, Error: failure,
			Outputs: &domain.RunnerTaskOutputs{WorkspaceIdentity: identity}}
		for range 2 {
			if err := tasks.CompleteFamilyTask(ctx, runner, current, outcome); err != nil {
				t.Fatalf("exact failed Runner result could not be recorded or replayed: %v", err)
			}
		}
		for range 4 {
			reconcile()
		}
		finished, err := other.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
		if err != nil || finished.ID != root.ID || finished.Status != "failed" || finished.Nodes["verify"].Attempt != 0 {
			t.Fatalf("first script failure did not settle the original graph: %q, %q, %v", finished.ID, finished.Status, err)
		}
		head, err := other.families.readHead(ctx, root.ID)
		if err != nil {
			t.Fatal(err)
		}
		failed, err := other.families.readGraph(ctx, head, childID)
		if err != nil || failed.Status != "failed" || failed.Nodes["shell"].Attempt != 2 ||
			failed.Nodes["shell"].Error != failure || failed.Nodes["shell"].Output != output || failed.Nodes["review"].Attempt != 0 {
			t.Fatalf("failed child lost its original result or entered approval: %q, %v", failed.Status, err)
		}
		var failureEvents, expiredEvents int
		for _, event := range failed.Events {
			if event.ID == "node.failed:"+current.TaskID && event.Type == "node.failed" {
				failureEvents++
			}
			if event.ID == "runner-lease-expired:"+offer.TaskID && event.Type == "runner.lease_expired" {
				expiredEvents++
			}
		}
		if failureEvents != 1 || expiredEvents != 1 {
			t.Fatalf("expected exact failure and preceding expired lease events, got %d and %d", failureEvents, expiredEvents)
		}
		if scenario == "first-failure" {
			stored, err := other.families.payload(ctx, root.ID, runFamilyWorkspaceKind, runFamilyWorkspaceKey)
			if err != nil || string(stored) != identity {
				t.Fatalf("first failure did not bind the original workspace: %v", err)
			}
		} else {
			// Recreate a terminal family written by the old Worker without a workspace marker.
			stmt := "DELETE FROM " + other.families.table + " WHERE root_id=? AND kind=? AND entry_id=?"
			if err := peer.Query(stmt, root.ID, runFamilyWorkspaceKind, runFamilyWorkspaceKey).WithContext(ctx).Consistency(gocql.LocalQuorum).Exec(); err != nil {
				t.Fatal(err)
			}
			if _, err := other.families.payload(ctx, root.ID, runFamilyWorkspaceKind, runFamilyWorkspaceKey); !errors.Is(err, gocql.ErrNotFound) {
				t.Fatalf("legacy fixture still had a workspace binding: %v", err)
			}
		}
		expireScyllaFamilyFixtureLease(t, ctx, other.families, root.ID)
		verifyScyllaFamilyCleanup(t, ctx, recovery, tasks, artifacts, held, "failure-cleanup-worker", dispatch, true)
		return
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
	peerArtifacts, err := OpenArtifactsRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	details, err := OpenExecutionRunHTTPRepo(other, peerArtifacts, tasks)
	if err != nil {
		t.Fatal(err)
	}
	view, found, err := details.RunViewContext(ctx, childID)
	if err != nil || !found || view.Nodes["review"].Status != "waiting_approval" || view.OwnerInstanceID != "" {
		t.Fatalf("selected HTTP store did not expose the scoped child approval: %t, %v", found, err)
	}
	access, found, err := details.RunAccess(childID)
	if err != nil || !found || access.ProjectID != scope.ProjectID || access.ID != childID || access.ResponsibleUserID != scope.ResponsibleUserID {
		t.Fatalf("approval access resolved the wrong child scope: %+v, %t, %v", access, found, err)
	}
	actor := FixedNativeApprovalActor{UserID: scope.ResponsibleUserID, Login: "family-handoff-owner"}
	decision := domain.HumanDecision{NodeID: "review", Reason: "original review evidence", Context: "confirmed the original result",
		Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}}
	viewer, err := registry.accounts.RefreshIdentity(domain.User{LoginName: "family-review-viewer"})
	if err != nil {
		t.Fatal(err)
	}
	project, found := registry.projects.Project(scope.ProjectID)
	if !found {
		t.Fatal("the original review project disappeared")
	}
	project.Members = append(project.Members, domain.ProjectMember{UserID: viewer.ID, Role: domain.ProjectRoleViewer})
	if err := registry.projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	viewerActor := FixedNativeApprovalActor{UserID: viewer.ID, Login: viewer.LoginName}
	if _, err := runs.ApproveFixedNativeRun(ctx, childID, scope.ProjectID, decision, viewerActor, artifacts); !errors.Is(err, ErrFixedNativeApprovalScope) {
		t.Fatalf("a read-only member could approve the child: %v", err)
	}
	if _, err := runs.ApproveFixedNativeRun(ctx, childID, "another-project", decision, actor, artifacts); !errors.Is(err, ErrFixedNativeApprovalScope) {
		t.Fatalf("another project could approve the child: %v", err)
	}
	stale := decision
	stale.Expected = &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 2}
	if _, err := runs.ApproveFixedNativeRun(ctx, childID, scope.ProjectID, stale, actor, artifacts); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("an expectation for another attempt could approve the child: %v", err)
	}
	if _, err := runs.ApproveFixedNativeRun(ctx, root.ID, scope.ProjectID, decision, actor, artifacts); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("the parent Run could consume its child's gate: %v", err)
	}
	rejection := domain.RejectRequest{NodeID: decision.NodeID, Expected: decision.Expected, Reason: decision.Reason, Context: decision.Context, TargetID: "shell"}
	if _, err := other.RejectFixedNativeRun(ctx, childID, scope.ProjectID, rejection, actor, tasks, peerArtifacts); !errors.Is(err, ErrFixedNativeReworkTarget) {
		t.Fatalf("an undeclared rework was accepted: %v", err)
	}
	expireScyllaFamilyFixtureLease(t, ctx, runs.families, root.ID)
	if scenario == "cancel-approval" {
		if err := recovery.CancelForProject(ctx, root.ID, scope.ProjectID); err != nil {
			t.Fatal(err)
		}
		if _, err := runs.ApproveFixedNativeRun(ctx, childID, scope.ProjectID, decision, actor, artifacts); !errors.Is(err, runstore.ErrRunDecisionStale) {
			t.Fatalf("a child gate accepted an approval after its root was cancelled: %v", err)
		}
		const worker = "family-gate-cancellation-worker"
		settleScyllaCancelledFamily(t, ctx, recovery, tasks, peerArtifacts, held, worker)
		view, found, err := details.RunViewContext(ctx, childID)
		if err != nil || !found || view.Status != "cancelled" || view.Nodes["review"].Status != "cancelled" ||
			view.Nodes["review"].Approval != nil || view.Nodes["shell"].Status != "succeeded" {
			t.Fatalf("cancellation did not close the old gate and preserve the earlier shell: %q, %t, %v", view.Status, found, err)
		}
		verifyScyllaFamilyCleanup(t, ctx, recovery, tasks, peerArtifacts, held, worker, dispatch, false)
		return
	}
	reject := scenario == "reject"
	if reject {
		rejection.TargetID = ""
		child, err = other.RejectFixedNativeRun(ctx, childID, scope.ProjectID, rejection, actor, tasks, peerArtifacts)
		if err != nil || child.Status != "failed" || child.Nodes["review"].Status != "failed" {
			t.Fatalf("the original child rejection was not committed: %q, %v", child.Status, err)
		}
	} else {
		peerDecision := decision
		peerDecision.Reason = "competing review evidence"
		attempts := make(chan error, 2)
		go func() {
			_, err := runs.ApproveFixedNativeRun(ctx, childID, scope.ProjectID, decision, actor, artifacts)
			attempts <- err
		}()
		go func() {
			_, err := other.ApproveFixedNativeRun(ctx, childID, scope.ProjectID, peerDecision, actor, peerArtifacts)
			attempts <- err
		}()
		first, second := <-attempts, <-attempts
		if !(first == nil && errors.Is(second, runstore.ErrRunDecisionStale) || second == nil && errors.Is(first, runstore.ErrRunDecisionStale)) {
			t.Fatalf("expected one committed decision and one stale decision, got %v and %v", first, second)
		}
	}
	view, found, err = details.RunViewContext(ctx, childID)
	if err != nil || !found || len(view.Artifacts) != 1 || view.Artifacts[0].NodeID != "review" {
		t.Fatalf("child decision must publish one original gate artifact: %t, %v", found, err)
	}
	_, body, err := details.OpenArtifactContent(ctx, childID, view.Artifacts[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	content, readErr := io.ReadAll(body)
	closeErr := body.Close()
	if readErr != nil || closeErr != nil || !strings.Contains(string(content), decision.Context) {
		t.Fatalf("the decision artifact lost its notes: %v, %v", readErr, closeErr)
	}
	if !reject && (view.Nodes["review"].Approval == nil || view.Nodes["review"].Approval.UserID != actor.UserID) {
		t.Fatal("the approval lost its authenticated actor")
	}
	if !reject {
		unpublished := decision
		if strings.Contains(string(content), decision.Reason) {
			unpublished.Reason = "competing review evidence"
		}
		loserID := fixedNativeApprovalBlobPrefix + artifactDigest([]byte(familyGateDecisionMarkdown(unpublished, actor, false)))
		if _, stream, err := peerArtifacts.OpenArtifactBlob(ctx, childID, loserID); !errors.Is(err, runstore.ErrArtifactNotFound) {
			if stream != nil {
				stream.Close()
			}
			t.Fatalf("the losing decision was visible as a child artifact: %v", err)
		}
	}
	const finalWorker = "after-human-gate-worker"
	advance := func() {
		t.Helper()
		if err := recovery.ReconcileHeldRunFamily(ctx, held, finalWorker, time.Minute, peerArtifacts, nil); err != nil {
			t.Fatal(err)
		}
	}
	for range 4 {
		advance()
	}
	currentRoot, err = other.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil || currentRoot.ID != root.ID || currentRoot.Nodes["call-child"].ChildRunID != childID {
		t.Fatalf("recovery lost the original dispatch or child: %q, %v", currentRoot.ID, err)
	}
	if reject {
		if currentRoot.Status != "failed" || currentRoot.Nodes["verify"].Status != "pending" {
			t.Fatalf("rejected child did not fail the parent before its next script: %s", currentRoot.Status)
		}
	} else {
		if currentRoot.Nodes["call-child"].Status != "succeeded" || currentRoot.Nodes["verify"].Status != "running" {
			t.Fatal("the replacement Worker did not advance the original parent after approval")
		}
		for _, node := range []string{"verify", "package"} {
			resumed, _, err := tasks.OfferFamilyTask(ctx, runner, 0)
			if err != nil || resumed.RootID != root.ID || resumed.Generation != next.Generation+1 {
				t.Fatalf("the replacement Worker did not publish the original next script: %+v, %v", resumed, err)
			}
			claim := runnertaskstore.FamilyClaim{FamilyOffer: resumed, Operation: newFixedRunTestOp(t).String()}
			leased, err := tasks.ClaimFamilyTask(ctx, runner, claim, time.Minute)
			if err != nil || leased.RunID != root.ID || leased.NodeID != node {
				t.Fatalf("cannot execute following node %q on original Run: %v", node, err)
			}
			if err := tasks.StartFamilyTask(ctx, runner, claim); err != nil {
				t.Fatal(err)
			}
			if err := tasks.CompleteFamilyTask(ctx, runner, claim, domain.RunnerTask{
				Status: domain.RunnerTaskSuccess, ExitCode: new(int), Result: node,
				Outputs: &domain.RunnerTaskOutputs{WorkspaceIdentity: artifactDigest([]byte("family workspace"))},
			}); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				advance()
			}
		}
	}
	verifyScyllaFamilyCleanup(t, ctx, recovery, tasks, peerArtifacts, held, finalWorker, dispatch, reject)
}

func verifyScyllaFamilyTaskCancellation(t *testing.T, ctx context.Context, coordinator *FixedAdmissionCoordinator,
	tasks *RunnerTasksRepo, artifacts *ArtifactsRepo, held FixedAdmissionTicket, runner domain.Runner,
	claim runnertaskstore.FamilyClaim, project string, dispatch runstore.Dispatch, started bool,
) {
	t.Helper()
	if allowed, err := coordinator.CanCancel(ctx, held.RunID); err != nil || !allowed {
		t.Fatalf("an active family root must expose the cancel action: %t, %v", allowed, err)
	}
	if err := coordinator.CancelForProject(ctx, held.RunID, "other-project"); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("cancellation reached a family in another project: %v", err)
	}
	for range 2 {
		if err := coordinator.CancelForProject(ctx, held.RunID, project); err != nil {
			t.Fatalf("root cancellation could not be retried: %v", err)
		}
	}
	observed, err := coordinator.runs.SealRunDispatch(dispatch.ProjectID, dispatch.DispatchKey)
	if err != nil || observed.ID != held.RunID || !observed.CancelRequested {
		t.Fatalf("Hub sealing must return the already accepted, cancelling family: %q, %v", observed.ID, err)
	}
	control, err := tasks.ControlFamilyTask(ctx, runner, claim)
	if err != nil || control.DesiredState != domain.RunnerTaskDesiredCancel {
		t.Fatalf("the original Runner did not observe cancellation: %q, %v", control.DesiredState, err)
	}
	if err := tasks.StartFamilyTask(ctx, runner, claim); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("the original claim could start a shell after cancellation: %v", err)
	}
	if offer, _, err := tasks.OfferFamilyTask(ctx, runner, 0); err != nil || offer.TaskID != "" {
		t.Fatalf("cancelled family offered a new task: %+v, %v", offer, err)
	}
	families := coordinator.runs.families
	expireScyllaFamilyFixtureLease(t, ctx, families, held.RunID)
	const worker = "family-task-cancellation-worker"
	if err := coordinator.ReconcileHeldRunFamily(ctx, held, worker, time.Minute, artifacts, tasks); err != nil {
		t.Fatal(err)
	}
	root, err := coordinator.runs.ReadRunSnapshot(held.RunID)
	load, loadErr := coordinator.queue.Load(ctx, runner.ID)
	if err != nil || loadErr != nil || !root.CancelRequested || domain.TerminalRunStatus(root.Status) || load.OccupiedRuns != 1 {
		t.Fatalf("Worker expiry settled a potentially active Runner: %q, %+v, %v, %v", root.Status, load, err, loadErr)
	}
	if err := tasks.CompleteFamilyTask(ctx, runner, claim, domain.RunnerTask{
		Status: domain.RunnerTaskSuccess, ExitCode: new(int),
		Outputs: &domain.RunnerTaskOutputs{WorkspaceIdentity: artifactDigest([]byte("family workspace"))},
	}); !errors.Is(err, runstore.ErrRunLeaseLost) && !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("the stale Runner could replace cancellation with success: %v", err)
	}
	outputs := &domain.RunnerTaskOutputs{WorkspaceNotPrepared: !started}
	if started {
		outputs.WorkspaceIdentity = artifactDigest([]byte("family workspace"))
	}
	stopped := domain.RunnerTask{Status: domain.RunnerTaskCanceled, Outputs: outputs, Error: "stopped after cancellation"}
	for range 2 {
		if err := tasks.CompleteFamilyTask(ctx, runner, claim, stopped); err != nil {
			t.Fatalf("the exact stop receipt could not survive Worker takeover: %v", err)
		}
	}
	settleScyllaCancelledFamily(t, ctx, coordinator, tasks, artifacts, held, worker)
	if started {
		verifyScyllaFamilyCleanup(t, ctx, coordinator, tasks, artifacts, held, worker, dispatch, false)
		return
	}
	if err := coordinator.ReconcileHeldRunFamily(ctx, held, worker, time.Minute, artifacts, tasks); err != nil {
		t.Fatal(err)
	}
	root, err = coordinator.runs.ReadRunSnapshot(held.RunID)
	settled, settleErr := coordinator.FamilyDispatchSettled(ctx, root)
	if err != nil || settleErr != nil || !settled || !root.WorkspaceCleanedAt.IsZero() || root.AdmissionState != FixedAdmissionReleased {
		t.Fatalf("preparation-free stop must release without fabricating a workspace receipt: %t, %v, %v", settled, err, settleErr)
	}
}

func settleScyllaCancelledFamily(t *testing.T, ctx context.Context, coordinator *FixedAdmissionCoordinator,
	tasks *RunnerTasksRepo, artifacts *ArtifactsRepo, held FixedAdmissionTicket, worker string,
) {
	t.Helper()
	for range 4 {
		if err := coordinator.ReconcileHeldRunFamily(ctx, held, worker, time.Minute, artifacts, tasks); err != nil {
			t.Fatal(err)
		}
		root, err := coordinator.runs.ReadRunSnapshot(held.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if root.Status == "cancelled" {
			if root.Nodes["call-child"].Status != "cancelled" || root.Nodes["verify"].Status != "cancelled" ||
				root.Nodes["verify"].Attempt != 0 || root.CancelRequested {
				t.Fatalf("cancellation left or started a descendant: %+v", root.Nodes)
			}
			return
		}
	}
	t.Fatal("the cancellation receipt did not settle the family graph")
}

func verifyScyllaFamilyCleanup(t *testing.T, ctx context.Context, coordinator *FixedAdmissionCoordinator, tasks *RunnerTasksRepo,
	artifacts *ArtifactsRepo, held FixedAdmissionTicket, worker string, dispatch runstore.Dispatch, loseReleaseAck bool,
) {
	t.Helper()
	reconcile := func() error {
		return coordinator.ReconcileHeldRunFamily(ctx, held, worker, time.Minute, artifacts, tasks)
	}
	read := func() domain.Run {
		t.Helper()
		run, err := coordinator.runs.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
		if err != nil || run.ID != held.RunID || !domain.TerminalRunStatus(run.Status) {
			t.Fatalf("expected the original terminal Run: %q %q, %v", run.ID, run.Status, err)
		}
		return run
	}
	checkSettled := func(expected bool) {
		t.Helper()
		if settled, err := coordinator.FamilyDispatchSettled(ctx, read()); err != nil || settled != expected {
			t.Fatalf("family dispatch eligibility = %t, want %t: %v", settled, expected, err)
		}
	}
	checkSettled(false)
	if err := reconcile(); !errors.Is(err, ErrFixedNativeCleanupPending) {
		t.Fatalf("a terminal family must wait for cleanup evidence: %v", err)
	}
	if load, err := coordinator.queue.Load(ctx, held.RunnerID); err != nil || load.OccupiedRuns != 1 {
		t.Fatalf("the original slot was released before cleanup: %+v, %v", load, err)
	}
	job, found, err := tasks.ClaimRunnerTask(held.RunnerID, []string{"terminal"}, time.Now(), time.Minute, true)
	identity := artifactDigest([]byte("family workspace"))
	if err != nil || !found || job.ID != nativeCleanupTaskID(held, "run-family") || job.Action != domain.RunnerTaskActionCleanupRun ||
		job.RunID != held.RunID || job.Workspace != "runs/"+held.RunID || job.ExpectedWorkspaceIdentity != identity || job.WorkspaceCleanupGeneration <= 0 {
		t.Fatalf("cleanup was not bound to the original workspace and Runner: %+v, %v", job, err)
	}
	if err := tasks.StartRunnerTask(job.ID, held.RunnerID, job.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	finish := func(outputs *domain.RunnerTaskOutputs) error {
		return tasks.CompleteRunnerTask(job.ID, job.RunnerID, job.Attempt, domain.RunnerTaskSuccess, new(int), "workspace cleaned", "", nil, outputs, time.Now())
	}
	if err := finish(&domain.RunnerTaskOutputs{WorkspaceIdentity: identity}); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("Runner cleanup completion lacked a durable witness: %v", err)
	}
	witness := artifactDigest([]byte("family workspace cleanup witness"))
	if err := finish(&domain.RunnerTaskOutputs{WorkspaceIdentity: strings.Repeat("f", 64), WorkspaceCleanupWitness: witness}); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("the cleanup of a replacement workspace was accepted: %v", err)
	}
	if err := finish(&domain.RunnerTaskOutputs{WorkspaceIdentity: identity, WorkspaceCleanupWitness: witness}); err != nil {
		t.Fatal(err)
	}
	checkSettled(false)
	if loseReleaseAck {
		head, _, cleanup, err := coordinator.runs.readFamilyCleanup(ctx, held.RunID)
		if err != nil || cleanup == nil || cleanup.canRelease() {
			t.Fatalf("expected original prepared cleanup: %v", err)
		}
		proof, err := tasks.workspaceCleanupTaskReceipt(ctx, cleanup.task())
		if err != nil {
			t.Fatal(err)
		}
		cleanup.Receipt = &proof
		proof.ReleaseOperation = cleanup.releaseOperation()
		if committed, err := coordinator.runs.families.writeFamilyCleanup(ctx, head, *cleanup, nil); err != nil || !committed {
			t.Fatalf("could not establish the interrupted release: %t, %v", committed, err)
		}
		if _, err := coordinator.queue.Release(ctx, held, cleanup.releaseOperation()); err != nil {
			t.Fatal(err)
		}
		checkSettled(false)
		if _, err := coordinator.PromoteNativeRunner(ctx, held.RunnerID); err != nil {
			t.Fatalf("a successor did not acknowledge the original release: %v", err)
		}
	} else {
		// Exercise dispatch reads while the cleanup acknowledgement changes
		// both the graph revision and the Runner release proof.
		terminal := read()
		started := make(chan struct{})
		polled := make(chan error, 1)
		go func() {
			close(started)
			for range 20 {
				if _, err := coordinator.FamilyDispatchSettled(ctx, terminal); err != nil {
					polled <- err
					return
				}
			}
			polled <- nil
		}()
		<-started
		releaseErr := reconcile()
		if err := errors.Join(releaseErr, <-polled); err != nil {
			t.Fatalf("release or concurrent dispatch lookup failed: %v", err)
		}
	}
	checkSettled(true)
	settled := read()
	if settled.AdmissionState != FixedAdmissionReleased || settled.WorkspaceCleanedAt.IsZero() {
		t.Fatal("original Run did not record cleaned workspace and released slot")
	}
	if _, err := coordinator.PromoteNativeRunner(ctx, held.RunnerID); err != nil {
		t.Fatal(err)
	}
	if replay := read(); replay.Revision != settled.Revision || !replay.WorkspaceCleanedAt.Equal(settled.WorkspaceCleanedAt) {
		t.Fatal("release replay changed the finished Run or cleanup timestamp")
	}
	if load, err := coordinator.queue.Load(ctx, held.RunnerID); err != nil || load.OccupiedRuns != 0 {
		t.Fatalf("Runner admission was not released exactly once: %+v, %v", load, err)
	}
}
