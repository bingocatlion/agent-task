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
	if _, err := claims.claimFamilyTask(ctx, forged, held.RunnerID, newFixedRunTestOp(t)); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("a forged queue payload was accepted: %v", err)
	}
	if _, err := claims.claimFamilyTask(ctx, candidate, "wrong-runner", newFixedRunTestOp(t)); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("a different Runner accepted a scoped candidate: %v", err)
	}
	forged = candidate
	forged.Project = "wrong-project"
	if _, err := claims.claimFamilyTask(ctx, forged, held.RunnerID, newFixedRunTestOp(t)); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("a different project accepted a scoped candidate: %v", err)
	}

	claimedToken := newFixedRunTestOp(t)
	competingToken := newFixedRunTestOp(t)
	start := make(chan struct{})
	results := make(chan error, 2)
	go func() {
		<-start
		_, err := coords.claimFamilyTask(ctx, candidate, held.RunnerID, claimedToken)
		results <- err
	}()
	go func() {
		<-start
		_, err := claims.claimFamilyTask(ctx, candidate, held.RunnerID, competingToken)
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
	task, err := coords.claimFamilyTask(ctx, candidate, held.RunnerID, receipt.Claim)
	if err != nil || task.ID != candidate.TaskID || task.RunID != child.ID || task.NodeID != work.NodeID ||
		task.Command != "printf family-work" || task.Workspace != "runs/"+root.ID+"/workspace" || task.Invocation == nil ||
		task.Invocation.RunID != child.ID || task.Invocation.NodeID != work.NodeID || task.Invocation.InvocationID != task.ID ||
		!task.Invocation.RequireWorkspaceIdentity || task.ExecutionLeaseOwner != "" || task.ExecutionLeaseGeneration != 0 {
		t.Fatalf("the winning replay did not return the same frozen script in the root workspace: %+v, %v", task, err)
	}
	if _, err := encodeTaskInput(task); !errors.Is(err, ErrRunnerTaskUnsupported) {
		t.Fatalf("the ordinary Runner queue accepted a family task: %v", err)
	}

	expireScyllaFamilyFixtureLease(t, ctx, coords, root.ID)
	next, err := claims.takeOver(ctx, root.ID, "next-family-worker", root.Generation, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coords.claimFamilyTask(ctx, pending, held.RunnerID, newFixedRunTestOp(t)); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("an old queued candidate was claimable after takeover: %v", err)
	}
	if _, err := coords.claimFamilyTask(ctx, candidate, held.RunnerID, receipt.Claim); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("an old claim replay was still authorized after takeover: %v", err)
	}
	if _, err := claims.stageFamilyTask(ctx, root.ID, work, next.Owner, next.Generation); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("a new generation reset an already claimed task: %v", err)
	}
	updated, err := claims.stageFamilyTask(ctx, root.ID, retry, next.Owner, next.Generation)
	if err != nil || updated.TaskID != pending.TaskID || updated.Digest != pending.Digest || updated.Generation != next.Generation {
		t.Fatalf("takeover did not preserve the unclaimed task identity: %+v, %v", updated, err)
	}
	recoverClaim := newFixedRunTestOp(t)
	if task, err := coords.claimFamilyTask(ctx, updated, held.RunnerID, recoverClaim); err != nil || task.ID != pending.TaskID {
		t.Fatalf("a successor's live candidate did not yield the original task: %q, %v", task.ID, err)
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
	if _, err := coords.claimFamilyTask(ctx, updated, held.RunnerID, recoverClaim); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("claim replay survived detachment of the original child: %v", err)
	}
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
