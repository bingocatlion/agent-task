// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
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
	outcome := verifyFamilyRunnerLifecycle(t, ctx, coords, claims, access, task)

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

	expireScyllaFamilyFixtureLease(t, ctx, coords, root.ID)
	next, err := claims.takeOver(ctx, root.ID, "next-family-worker", root.Generation, time.Minute)
	if err != nil {
		t.Fatal(err)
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
	if done, found, err := claims.readFamilyTaskResult(ctx, root.ID, work, next.Owner, next.Generation); err != nil ||
		!found || done.Result != outcome.Result || done.Outputs.WorkspaceIdentity != outcome.Outputs.WorkspaceIdentity {
		t.Fatalf("successor did not recover the committed result from the root partition: %t %q %v", found, done.Result, err)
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

	head, err := claims.readHead(ctx, root.ID)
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
	access runFamilyTaskAccess, claimed domain.RunnerTask,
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
			{ID: "work", Type: "script", ScriptLanguage: "shell", Script: "printf family-work"},
			{ID: "verify", Type: "script", ScriptLanguage: "shell", Script: "printf family-verify"},
			{ID: "prepare", Type: "script", ScriptLanguage: "shell", Script: "printf family-prepare"},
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
