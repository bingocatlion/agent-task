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

func TestScyllaExecutionRunFamilyRunnerIntentAndClaim(t *testing.T) {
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
	other, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(other.Close)
	worker, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runner, err := OpenRunsRepo(ctx, other, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := OpenFixedAdmissionQueue(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	held, grant, _ := prepareFamilyHandoffFixture(t, ctx, session, keyspace, worker, queue)
	artifacts, err := OpenArtifactsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	coordinator := &FixedAdmissionCoordinator{runs: runner, queue: queue}
	fence := FixedWorkerLeaseFence{FirstClaim: grant.Guard, WorkerID: grant.WorkerID, Generation: grant.Generation}
	handle, err := worker.BeginRunFamilyHandoff(ctx, fence, newFixedRunTestOp(t))
	if err != nil {
		t.Fatal(err)
	}
	root, err := runner.ResumeRunFamilyHandoff(ctx, handle)
	if err != nil {
		t.Fatal(err)
	}
	child := prepareFamilyRunnerScriptChild(t, ctx, worker, keyspace, root)
	work := runFamilyTaskNode{RunID: child.ID, NodeID: "work", Attempt: 1}
	retry := runFamilyTaskNode{RunID: child.ID, NodeID: "verify", Attempt: 1}
	coords := worker.families
	claims := runner.families
	verifyFamilyRunnerProtocol(t, ctx, session, other, keyspace, root, child.ID, held.RunnerID, coords)

	if _, err := coords.stageFamilyTask(ctx, root.ID, work, "wrong-owner", root.Generation); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("wrong Worker staged a Runner intent: %v", err)
	}
	wrongAttempt := work
	wrongAttempt.Attempt++
	if _, err := coords.stageFamilyTask(ctx, root.ID, wrongAttempt, root.OwnerInstanceID, root.Generation); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("Worker staged a different node attempt: %v", err)
	}
	candidate, err := coords.stageFamilyTask(ctx, root.ID, work, root.OwnerInstanceID, root.Generation)
	if err != nil {
		t.Fatal(err)
	}
	pending, err := coords.stageFamilyTask(ctx, root.ID, retry, root.OwnerInstanceID, root.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if replay, err := claims.stageFamilyTask(ctx, root.ID, work, root.OwnerInstanceID, root.Generation); err != nil || replay != candidate {
		t.Fatalf("replaying staging changed the task identity: %+v, %v", replay, err)
	}
	forged := candidate
	forged.Digest = pending.Digest
	if _, err := claims.claimFamilyTask(ctx, forged, held.RunnerID, newFixedRunTestOp(t), time.Minute); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("a forged queue payload was accepted: %v", err)
	}
	if _, err := claims.claimFamilyTask(ctx, candidate, "wrong-runner", newFixedRunTestOp(t), time.Minute); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("a different Runner accepted a scoped candidate: %v", err)
	}
	forged = candidate
	forged.Project = "wrong-project"
	if _, err := claims.claimFamilyTask(ctx, forged, held.RunnerID, newFixedRunTestOp(t), time.Minute); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("a different project accepted a scoped candidate: %v", err)
	}

	claimedToken := newFixedRunTestOp(t)
	competingToken := newFixedRunTestOp(t)
	start := make(chan struct{})
	results := make(chan error, 2)
	go func() {
		<-start
		_, err := coords.claimFamilyTask(ctx, candidate, held.RunnerID, claimedToken, time.Minute)
		results <- err
	}()
	go func() {
		<-start
		_, err := claims.claimFamilyTask(ctx, candidate, held.RunnerID, competingToken, time.Minute)
		results <- err
	}()
	close(start)
	wins := 0
	for range 2 {
		if err := <-results; err == nil {
			wins++
		} else if !errors.Is(err, runnertaskstore.ErrTaskConflict) {
			t.Fatal(err)
		}
	}
	receipt, _, err := claims.readFamilyTask(ctx, candidate)
	if wins != 1 || err != nil || receipt.Claim != claimedToken && receipt.Claim != competingToken {
		t.Fatalf("distinct claims did not produce exactly one durable winner: %d, %+v, %v", wins, receipt, err)
	}
	task, err := coords.claimFamilyTask(ctx, candidate, held.RunnerID, receipt.Claim, time.Minute)
	if err != nil || task.ID != candidate.TaskID || task.RunID != child.ID || task.NodeID != work.NodeID ||
		task.Command != "printf family-work" || task.Workspace != "runs/"+root.ID+"/workspace" || task.Invocation == nil ||
		task.Invocation.RunID != child.ID || task.Invocation.NodeID != work.NodeID || task.Invocation.InvocationID != task.ID ||
		task.Invocation.WorkspaceRunID != root.ID || !task.Invocation.RequireWorkspaceIdentity || task.ExecutionLeaseOwner != "" || task.ExecutionLeaseGeneration != 0 {
		t.Fatalf("the winning replay did not return the same frozen script in the root workspace: %+v, %v", task, err)
	}
	if _, err := encodeTaskInput(task); !errors.Is(err, ErrRunnerTaskUnsupported) {
		t.Fatalf("the ordinary Runner queue accepted a family task: %v", err)
	}

	access := runFamilyTaskAccess{Candidate: candidate, Runner: held.RunnerID, Claim: receipt.Claim}
	outcome := verifyFamilyRunnerLifecycle(t, ctx, coords, claims, access, task, artifacts)

	preparingNode := runFamilyTaskNode{RunID: child.ID, NodeID: "prepare", Attempt: 1}
	preparing, err := coords.stageFamilyTask(ctx, root.ID, preparingNode, root.OwnerInstanceID, root.Generation)
	if err != nil {
		t.Fatal(err)
	}
	preparingClaim := newFixedRunTestOp(t)
	prepareFailed, err := claims.claimFamilyTask(ctx, preparing, held.RunnerID, preparingClaim, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	prepareFailed.Status, prepareFailed.Error = domain.RunnerTaskFailed, "workspace preparation failed"
	if err := claims.finishFamilyTask(ctx, runFamilyTaskAccess{Candidate: preparing, Runner: held.RunnerID, Claim: preparingClaim}, prepareFailed); err != nil {
		t.Fatalf("Runner could not report a workspace preparation failure: %v", err)
	}

	if _, _, err := coordinator.applyFixedAdmissionTicketInScope(ctx, held, promoteNative); err != nil {
		t.Fatalf("recovery could not acknowledge the original Held projection: %v", err)
	}
	if pending, err := queue.Pending(ctx, held.RunnerID, fixedAdmissionRecoveryLimit); err != nil || len(pending) != 0 {
		t.Fatalf("the original Held projection is still pending: %v, %v", pending, err)
	}

	const successor = "next-family-worker"
	if err := coordinator.ReconcileHeldRunFamily(ctx, held, successor, time.Minute, artifacts, nil); err != nil {
		t.Fatal(err)
	}
	if receipt, _, err := claims.readFamilyTask(ctx, candidate); err != nil || receipt.AppliedRevision != 0 {
		t.Fatalf("a foreign Worker projected the result under the original live lease: %+v, %v", receipt, err)
	}
	expireScyllaFamilyFixtureLease(t, ctx, coords, root.ID)
	if err := coordinator.ReconcileHeldRunFamily(ctx, held, successor, time.Minute, artifacts, nil); err != nil {
		t.Fatalf("the production recovery coordinator could not apply the original result: %v", err)
	}
	head, err := claims.readHead(ctx, root.ID)
	if err != nil || head.lease.Owner != successor || head.lease.Generation != root.Generation+1 {
		t.Fatalf("the production recovery coordinator failed to take over the original lease: %+v, %v", head.lease, err)
	}
	next := head.lease
	settled, err := claims.readGraph(ctx, head, child.ID)
	if err != nil {
		t.Fatal(err)
	}
	projected, _, err := coords.readFamilyTask(ctx, candidate)
	if err != nil || projected.AppliedRevision != settled.Revision || settled.Status != "running" ||
		settled.Nodes["work"].Status != "succeeded" || settled.Nodes["work"].Output != outcome.Result ||
		len(settled.Events) != 1 || settled.Events[0].ID != "node.succeeded:"+candidate.TaskID ||
		len(settled.Artifacts) != 1 || settled.Artifacts[0].BlobID != outcome.Outputs.FileBlobs["result.txt"].ID ||
		settled.Artifacts[0].SHA256 != outcome.Outputs.FileBlobs["result.txt"].SHA256 {
		t.Fatalf("exact result, artifact, or consumption receipt missing from the original node: %+v, %v", settled, err)
	}
	if _, found, err := coordinator.queue.ReadTicket(ctx, held.RunnerID, root.ID); !found || err != nil {
		t.Fatalf("result projection released the original Runner slot: %t, %v", found, err)
	}
	public, err := runner.ReadRunSnapshot(root.ID)
	if err != nil || public.ID != root.ID || public.Nodes["call-child"].ChildRunID != child.ID ||
		public.OwnerInstanceID != "" || !public.LeaseUntil.IsZero() {
		t.Fatalf("public root did not use the transferred graph: %q, %v", public.ID, err)
	}
	load, err := queue.Load(ctx, held.RunnerID)
	if err != nil || load.OccupiedRuns != 1 {
		t.Fatalf("projection changed held capacity: %+v, %v", load, err)
	}
	if _, err := coords.claimFamilyTask(ctx, pending, held.RunnerID, newFixedRunTestOp(t), time.Minute); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("an old queued candidate was claimable after takeover: %v", err)
	}
	if _, err := coords.claimFamilyTask(ctx, candidate, held.RunnerID, receipt.Claim, time.Minute); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("an old claim replay was still authorized after takeover: %v", err)
	}
	if _, err := coords.startFamilyTask(ctx, access); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("old Runner restarted the task after Worker takeover: %v", err)
	}
	if _, err := coords.renewFamilyTask(ctx, access, *task.LeaseUntil, time.Minute); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("old Runner renewed the task after Worker takeover: %v", err)
	}
	obsolete := outcome
	obsolete.Result = "late replacement"
	if err := coords.finishFamilyTask(ctx, access, obsolete); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("late Runner changed a completed result after takeover: %v", err)
	}
	if err := coords.finishFamilyTask(ctx, access, outcome); err != nil {
		t.Fatalf("lost completion response could not recover the exact report: %v", err)
	}
	if done, found, err := claims.readFamilyTaskResult(ctx, root.ID, preparingNode, next.Owner, next.Generation); err != nil ||
		!found || done.Error != prepareFailed.Error {
		t.Fatalf("successor did not recover the pending preparation failure: %t %q %v", found, done.Error, err)
	}
	if _, _, err := coords.readFamilyTaskResult(ctx, root.ID, work, root.OwnerInstanceID, root.Generation); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("old Worker read a current settlement grant: %v", err)
	}

	if _, err := claims.stageFamilyTask(ctx, root.ID, work, next.Owner, next.Generation); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("a new generation reset an already claimed task: %v", err)
	}
	updated, err := claims.stageFamilyTask(ctx, root.ID, retry, next.Owner, next.Generation)
	if err != nil || updated.TaskID != pending.TaskID || updated.Digest != pending.Digest || updated.Generation != next.Generation {
		t.Fatalf("takeover did not preserve the unclaimed task identity: %+v, %v", updated, err)
	}
	recoverClaim := newFixedRunTestOp(t)
	shortTask, err := coords.claimFamilyTask(ctx, updated, held.RunnerID, recoverClaim, 350*time.Millisecond)
	if err != nil || shortTask.ID != pending.TaskID || shortTask.LeaseUntil == nil {
		t.Fatalf("a successor's live candidate did not yield the original task lease: %q, %v", shortTask.ID, err)
	}
	select {
	case <-time.After(time.Until(*shortTask.LeaseUntil) + 50*time.Millisecond):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	staleAccess := runFamilyTaskAccess{Candidate: updated, Runner: held.RunnerID, Claim: recoverClaim}
	if _, err := claims.startFamilyTask(ctx, staleAccess); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("an expired Runner lease remained usable with a live Worker: %v", err)
	}
	if _, err := coords.claimFamilyTask(ctx, updated, held.RunnerID, recoverClaim, time.Minute); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("replaying an expired Runner claim reopened its lease: %v", err)
	}

	if err := coordinator.ReconcileHeldRunFamily(ctx, held, successor, 4*time.Minute, artifacts, nil); err != nil {
		t.Fatal(err)
	}
	head, err = claims.readHead(ctx, root.ID)
	if err != nil || !head.lease.Until.After(next.Until) || head.lease.Generation != next.Generation {
		t.Fatalf("Worker did not renew the same generation while applying the next result: %+v, %v", head.lease, err)
	}
	settled, err = claims.readGraph(ctx, head, child.ID)
	if err != nil || settled.Nodes["prepare"].Status != "failed" || settled.Nodes["prepare"].Error != prepareFailed.Error ||
		len(settled.Events) != 2 || len(settled.Artifacts) != 1 {
		t.Fatalf("reconcile replay duplicated the first result or failed to project the second: %+v, %v", settled, err)
	}
	verifyFamilyReplacementRejected(t, ctx, coordinator, coords, held, root.ID, child.ID, head.lease, artifacts)
	head, err = claims.readHead(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	root, err = claims.readGraph(ctx, head, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	root.Nodes["call-child"].ChildRunID = ""
	if err := claims.writeGraph(ctx, root.ID, root, next.Owner, next.Generation); err != nil {
		t.Fatal(err)
	}
	if _, err := coords.claimFamilyTask(ctx, updated, held.RunnerID, recoverClaim, time.Minute); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("claim replay survived detachment of the original child: %v", err)
	}
	if _, _, err := claims.readFamilyTaskResult(ctx, root.ID, work, next.Owner, next.Generation); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("detached child result still authorized a settlement: %v", err)
	}
}

func verifyFamilyRunnerLifecycle(t *testing.T, ctx context.Context, first, second runFamilyAuthority,
	access runFamilyTaskAccess, claimed domain.RunnerTask, artifacts *ArtifactsRepo,
) domain.RunnerTask {
	t.Helper()
	if claimed.Status != domain.RunnerTaskLeased || claimed.Attempt != 1 || claimed.LeaseUntil == nil ||
		claimed.LeaseOwner != access.Runner || claimed.StartedAt != nil {
		t.Fatalf("claim failed to return a usable Runner lease: %+v", claimed)
	}
	exit := 0
	outcome := claimed
	outcome.Status, outcome.ExitCode, outcome.Result = domain.RunnerTaskSuccess, &exit, "family output"
	outcome.Outputs = &domain.RunnerTaskOutputs{WorkspaceIdentity: artifactDigest([]byte("family workspace"))}
	if err := first.finishFamilyTask(ctx, access, outcome); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("Runner completed without committing start: %v", err)
	}
	preparing, err := second.renewFamilyTask(ctx, access, *claimed.LeaseUntil, 2*time.Minute)
	if err != nil || preparing.StartedAt != nil || preparing.LeaseUntil == nil || !preparing.LeaseUntil.After(*claimed.LeaseUntil) {
		t.Fatalf("Runner could not renew while preparing its workspace: %+v, %v", preparing, err)
	}
	forged := access
	forged.Claim = newFixedRunTestOp(t)
	if _, err := second.startFamilyTask(ctx, forged); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("a different claim started the original task: %v", err)
	}
	started, err := first.startFamilyTask(ctx, access)
	if err != nil || started.Status != domain.RunnerTaskRunning || started.StartedAt == nil ||
		started.LeaseUntil == nil || !started.LeaseUntil.Equal(*preparing.LeaseUntil) {
		t.Fatalf("could not start the original task under its claim: %+v, %v", started, err)
	}
	replayed, err := second.startFamilyTask(ctx, access)
	if err != nil || replayed.StartedAt == nil || !replayed.StartedAt.Equal(*started.StartedAt) {
		t.Fatalf("start replay replaced the original timestamp: %+v, %v", replayed, err)
	}
	candidate := access.Candidate
	if _, err := second.claimFamilyTask(ctx, candidate, access.Runner, access.Claim, time.Minute); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("replaying the claim returned already started work again: %v", err)
	}
	renewed, err := second.renewFamilyTask(ctx, access, *started.LeaseUntil, 3*time.Minute)
	if err != nil || renewed.LeaseUntil == nil || !renewed.LeaseUntil.After(*started.LeaseUntil) {
		t.Fatalf("live task did not renew: %+v, %v", renewed, err)
	}
	replayed, err = first.renewFamilyTask(ctx, access, *started.LeaseUntil, 3*time.Minute)
	if err != nil || replayed.LeaseUntil == nil || !replayed.LeaseUntil.Equal(*renewed.LeaseUntil) {
		t.Fatalf("a lost renewal response extended the lease twice: %+v, %v", replayed, err)
	}
	if _, err := first.renewFamilyTask(ctx, access, *started.LeaseUntil, 4*time.Minute); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("changed renewal replay extended the original lease: %v", err)
	}
	if _, err := second.renewFamilyTask(ctx, access, *renewed.LeaseUntil, 4*time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := first.renewFamilyTask(ctx, access, *started.LeaseUntil, 3*time.Minute); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("an older renewal survived a later heartbeat: %v", err)
	}

	if _, err := artifacts.saveFamilyTaskArtifact(ctx, access, "undeclared.txt", strings.NewReader("forged")); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("a Runner could stage content outside the frozen artifact declaration: %v", err)
	}
	blob, err := artifacts.saveFamilyTaskArtifact(ctx, access, "result.txt", strings.NewReader("family artifact"))
	if err != nil || blob.ID != domain.RunnerOutputBlobID(claimed.ID, "result.txt", claimed.Attempt) {
		t.Fatalf("could not stage the declared result in the original child: %+v, %v", blob, err)
	}
	outcome.Outputs.FileBlobs = map[string]domain.ArtifactBlob{"result.txt": blob}
	bad := outcome
	bad.Outputs = nil
	if err := first.finishFamilyTask(ctx, access, bad); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("a successful result without workspace identity was accepted: %v", err)
	}
	if err := second.finishFamilyTask(ctx, access, outcome); err != nil {
		t.Fatal(err)
	}
	if err := first.finishFamilyTask(ctx, access, outcome); err != nil {
		t.Fatalf("an exact completion replay was not acknowledged: %v", err)
	}
	if _, _, err := first.readFamilyTaskResult(ctx, candidate.Root, candidate.Node, "wrong-worker", candidate.Generation); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("an unrelated Worker recovered the result: %v", err)
	}
	return outcome
}

func prepareFamilyRunnerScriptChild(t *testing.T, ctx context.Context, worker *RunsRepo, keyspace string, root domain.Run) domain.Run {
	t.Helper()
	root.Nodes["call-child"].Status, root.Nodes["call-child"].Attempt = "running", 1
	if err := worker.families.writeGraph(ctx, root.ID, root, root.OwnerInstanceID, root.Generation); err != nil {
		t.Fatal(err)
	}
	draft := scyllaFamilyChildFixture(root, "call-child", "family-handoff-child", "work", "")
	workflows, err := OpenWorkflowsRepo(ctx, worker.session, keyspace, workflowstore.Lookups{})
	if err != nil {
		t.Fatal(err)
	}
	definition := saveScyllaWorkflow(t, workflows, domain.WorkflowDefinition{ID: draft.WorkflowID, Name: "Family scripts",
		ProjectID: draft.ExecutionContext.ProjectID, AutoSelectSandbox: true,
		Nodes: []domain.WorkflowNode{
			{ID: "work", Type: "script", ScriptLanguage: "shell", Script: "printf family-work",
				ArtifactOutputs: []domain.ArtifactContract{{Name: "Result", Path: "result.txt", Required: true}}},
			{ID: "verify", Type: "script", ScriptLanguage: "shell", Script: "printf family-verify"},
			{ID: "prepare", Type: "script", ScriptLanguage: "shell", Script: "printf family-prepare"},
			{ID: "replace", Type: "script", ScriptLanguage: "shell", Script: "printf replacement"},
			{ID: "session", Type: "script", ScriptLanguage: "shell", Script: "printf session"},
		},
	})
	definition, err = workflows.PublishWorkflow(definition.ID)
	if err != nil {
		t.Fatal(err)
	}
	definition.AutoSelectSandbox = false
	definition.SandboxProfileID, definition.SandboxSnapshot = root.WorkflowSnapshot.SandboxProfileID, root.WorkflowSnapshot.SandboxSnapshot
	draft.WorkflowSnapshot = definition
	draft.Nodes["verify"] = &domain.NodeRun{NodeID: "verify", Status: "pending"}
	draft.Nodes["prepare"] = &domain.NodeRun{NodeID: "prepare", Status: "pending"}
	draft.Nodes["replace"] = &domain.NodeRun{NodeID: "replace", Status: "pending"}
	draft.Nodes["session"] = &domain.NodeRun{NodeID: "session", Status: "pending"}
	child, created, err := worker.families.attach(ctx, root.ID, draft, root.OwnerInstanceID, root.Generation, 1)
	if err != nil || !created {
		t.Fatalf("attach script child to the transferred root: %t, %v", created, err)
	}
	for _, node := range child.Nodes {
		node.Status, node.Attempt = "running", 1
	}
	if err := worker.families.writeGraph(ctx, root.ID, child, root.OwnerInstanceID, root.Generation); err != nil {
		t.Fatal(err)
	}
	return child
}

func verifyFamilyReplacementRejected(t *testing.T, ctx context.Context, coordinator *FixedAdmissionCoordinator,
	authority runFamilyAuthority, held FixedAdmissionTicket, root, child string, lease runstore.Lease, artifacts *ArtifactsRepo,
) {
	t.Helper()
	node := runFamilyTaskNode{RunID: child, NodeID: "replace", Attempt: 1}
	candidate, err := authority.stageFamilyTask(ctx, root, node, lease.Owner, lease.Generation)
	if err != nil {
		t.Fatal(err)
	}
	access := runFamilyTaskAccess{Candidate: candidate, Runner: held.RunnerID, Claim: newFixedRunTestOp(t)}
	task, err := authority.claimFamilyTask(ctx, candidate, access.Runner, access.Claim, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := authority.startFamilyTask(ctx, access); err != nil {
		t.Fatal(err)
	}
	task.Status, task.ExitCode = domain.RunnerTaskSuccess, new(int)
	task.Outputs = &domain.RunnerTaskOutputs{WorkspaceIdentity: artifactDigest([]byte("replacement workspace"))}
	if err := authority.finishFamilyTask(ctx, access, task); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.ReconcileHeldRunFamily(ctx, held, lease.Owner, time.Minute, artifacts, nil); !errors.Is(err, ErrFixedAdmissionCleanupRequired) {
		t.Fatalf("result from a replacement workspace advanced the family: %v", err)
	}
	head, err := authority.readHead(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	run, err := authority.readGraph(ctx, head, child)
	if err != nil || run.Nodes["replace"].Status != "running" || len(run.Events) != 2 {
		t.Fatalf("replacement workspace left visible graph evidence: %q, %v", run.Status, err)
	}
}
