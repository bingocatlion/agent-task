// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoNestedRunLinksAtomicallyAcrossWorkersAndFencesAttempts(t *testing.T) {
	f, api, worker, root, catalog := newMongoNestedRunFixture(t)
	const childWorkflow, nodeID = "nested-child", "call"
	definition := saveNestedWorkflow(t, catalog, root.ExecutionContext.ProjectID, childWorkflow,
		domain.WorkflowNode{ID: "build", Name: "Build", Type: "approval"})
	proposed := proposedNestedRun(root, nodeID, definition)
	newDefinition := definition
	newDefinition.Name = "Edited nested workflow"
	newDefinition = saveMongoWorkflow(t, catalog, newDefinition)
	if _, created, err := worker.CreateOrAttachChildRun(f.ctx, proposed, root.OwnerInstanceID, root.Generation, 1); created || !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("obsolete child catalog revision was accepted: %t %v", created, err)
	}
	proposed = proposedNestedRun(root, nodeID, newDefinition)
	for _, try := range []struct {
		owner string
		gen   int
		try   int
		err   error
	}{
		{"stale-worker", root.Generation, 1, runstore.ErrRunLeaseLost},
		{root.OwnerInstanceID, root.Generation + 1, 1, runstore.ErrRunLeaseLost},
		{root.OwnerInstanceID, root.Generation, 2, runstore.ErrRunChildConflict},
	} {
		if got, created, err := worker.CreateOrAttachChildRun(f.ctx, proposed, try.owner, try.gen, try.try); created || got.ID != "" || !errors.Is(err, try.err) {
			t.Fatalf("stale parent claim was accepted: id=%q created=%v error=%v", got.ID, created, err)
		}
	}
	foreign := proposed
	foreign.ExecutionContext.ResponsibleUserID++
	if _, created, err := worker.CreateOrAttachChildRun(f.ctx, foreign, root.OwnerInstanceID, root.Generation, 1); created || !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("non-root authority started a child: %t %v", created, err)
	}
	entries := f.runs.db.Collection(runEntries)
	poison, err := encodeEntry(root.ID, eventEntry, int64(len(root.Events)), "abort-child-publication",
		domain.RunEvent{ID: "abort-child-publication", RunID: root.ID, Type: "fixture", Timestamp: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entries.InsertOne(f.ctx, poison); err != nil {
		t.Fatal(err)
	}
	if _, created, err := worker.CreateOrAttachChildRun(f.ctx, proposed, root.OwnerInstanceID, root.Generation, 1); err == nil || created {
		t.Fatal("a parent event conflict still published its child")
	}
	requireCount(t, f.ctx, f.runs.db.Collection(runChildren), bson.D{}, 0)
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), bson.D{{Key: "parent_run_id", Value: root.ID}}, 0)
	if _, err := entries.DeleteOne(f.ctx, append(runKindFilter(root.ID, eventEntry), bson.E{Key: "key", Value: poison.Key})); err != nil {
		t.Fatal(err)
	}
	if old, ok := api.RunState(root.ID); !ok || old.Nodes[nodeID].ChildRunID != "" || old.Revision != root.Revision {
		t.Fatal("aborted publication left a canonical child link or incremented revision")
	}
	type result struct {
		run   domain.Run
		fresh bool
		err   error
	}
	var workers sync.WaitGroup
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, st := range []*FixedTargetLifecycle{api, worker} {
		workers.Go(func() {
			<-start
			run, fresh, err := st.CreateOrAttachChildRun(f.ctx, proposed, root.OwnerInstanceID, root.Generation, 1)
			results <- result{run, fresh, err}
		})
	}
	close(start)
	workers.Wait()
	close(results)
	childID := childAttemptKey{ParentID: root.ID, NodeID: nodeID, Attempt: 1}.runID()
	fresh := 0
	for result := range results {
		if result.err != nil || result.run.ID != childID || result.run.Generation != 0 || result.run.OwnerInstanceID != "" ||
			result.run.AdmissionState != "" || !childMatchesWorkspace(root, result.run) {
			t.Fatalf("concurrent child publication returned an inconsistent child: id=%q created=%v error=%v", result.run.ID, result.fresh, result.err)
		}
		if result.fresh {
			fresh++
		}
	}
	if fresh != 1 {
		t.Fatalf("got %d independent child publications, want one", fresh)
	}
	parent, ok := worker.RunState(root.ID)
	if !ok || parent.Nodes[nodeID].ChildRunID != childID || parent.Revision != root.Revision+1 || len(parent.Events) != len(root.Events)+1 ||
		parent.Events[len(parent.Events)-1].Type != "sop.started" {
		t.Fatal("single child receipt did not publish the authoritative parent node and event together")
	}
	requireCount(t, f.ctx, f.runs.db.Collection(runSnapshots), admissionFilter(runstore.RunnerAdmissionBucketKey(root.ExecutionContext.ExecutionRunnerID), "held"), 1)
	if err := catalog.DeleteWorkflow(childWorkflow); err != nil {
		t.Fatal(err)
	}
	if replay, created, err := api.CreateOrAttachChildRun(f.ctx, proposed, root.OwnerInstanceID, root.Generation, 1); err != nil || created || replay.ID != childID {
		t.Fatalf("published child lost reattachment after deletion of its catalog item: id=%q created=%v err=%v", replay.ID, created, err)
	}
	if err := worker.TryAcquireRunLease(childID, "child-worker", 0, time.Minute); err != nil {
		t.Fatal(err)
	}
	child, _ := worker.RunState(childID)
	child.Status = "succeeded"
	if err := worker.PutRun(child); err != nil {
		t.Fatal(err)
	}
	if err := api.DeleteRun(childID); err != nil {
		t.Fatal(err)
	}
	if reused, created, err := api.CreateDispatchedRunContext(f.ctx, fixedTargetRun(childID, root.ExecutionContext.ProjectID, root.ExecutionContext.ExecutionRunnerID,
		root.ExecutionContext.ResponsibleUserID), fixtureDispatch(root.ExecutionContext.ProjectID, "reuse-child-id")); reused.ID != "" || created || !errors.Is(err, runstore.ErrRunIDAlreadyDispatched) {
		t.Fatalf("root dispatch reused retired child ID: id=%q created=%t err=%v", reused.ID, created, err)
	}
	parent, _ = api.RunState(root.ID)
	parent.Nodes[nodeID].ChildRunID = ""
	if err := api.PutRun(parent); err != nil {
		t.Fatal(err)
	}
	newDefinition.Revision = 0
	newDefinition = saveMongoWorkflow(t, catalog, newDefinition)
	proposed = proposedNestedRun(root, nodeID, newDefinition)
	if _, created, err := worker.CreateOrAttachChildRun(f.ctx, proposed, root.OwnerInstanceID, root.Generation, 1); created || !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("cleared parent pointer allowed same-attempt resurrection: %t %v", created, err)
	}
	parent, _ = api.RunState(root.ID)
	parent.Nodes[nodeID].Attempt++
	if err := api.PutRun(parent); err != nil {
		t.Fatal(err)
	}
	if retry, created, err := worker.CreateOrAttachChildRun(f.ctx, proposed, root.OwnerInstanceID, root.Generation, 2); err != nil || !created || retry.ID == childID {
		t.Fatalf("a legitimate new attempt could not start its own child: id=%q created=%v err=%v", retry.ID, created, err)
	}
	requireCount(t, f.ctx, f.runs.db.Collection(runChildren), bson.D{}, 2)
}

func TestMongoNestedRunObeysRootCancelAndProtectsSharedWorkspace(t *testing.T) {
	f, api, worker, root, catalog := newMongoNestedRunFixture(t)
	project, runnerID := root.ExecutionContext.ProjectID, root.ExecutionContext.ExecutionRunnerID
	childWorkflow := saveNestedWorkflow(t, catalog, project, "nested-child",
		domain.WorkflowNode{ID: "join", Name: "Nested call", Type: "sop", SOPWorkflowID: "nested-grandchild"},
		domain.WorkflowNode{ID: "worker", Name: "Work", Type: "approval"})
	grandWorkflow := saveNestedWorkflow(t, catalog, project, "nested-grandchild",
		domain.WorkflowNode{ID: "build", Name: "Build", Type: "approval"})
	child, created, err := api.CreateOrAttachChildRun(f.ctx, proposedNestedRun(root, "call", childWorkflow), root.OwnerInstanceID, root.Generation, 1)
	if err != nil || !created {
		t.Fatalf("create child: %t %v", created, err)
	}
	if err := worker.TryAcquireRunLease(child.ID, "child-worker", 0, time.Minute); err != nil {
		t.Fatal(err)
	}
	child, _ = worker.RunState(child.ID)
	for _, nodeID := range []string{"join", "worker"} {
		child.Nodes[nodeID].Attempt, child.Nodes[nodeID].Status = 1, "running"
	}
	if err := worker.PutRun(child); err != nil {
		t.Fatal(err)
	}
	child, _ = worker.RunState(child.ID)
	task := domain.RunnerTask{ID: "nested-child-task", RunID: child.ID, NodeID: "worker", RunnerID: runnerID, Provider: "terminal",
		Workspace: "runs/" + root.ID + "/workspace", Invocation: &domain.RunnerInvocation{RunID: child.ID, NodeID: "worker"},
		ExecutionLeaseOwner: child.OwnerInstanceID, ExecutionLeaseGeneration: child.Generation, ExecutionNodeAttempt: 1}
	for _, bad := range []domain.RunnerTask{
		func() domain.RunnerTask { bad := task; bad.ExecutionLeaseGeneration++; return bad }(),
		func() domain.RunnerTask { bad := task; bad.ExecutionNodeAttempt++; return bad }(),
		func() domain.RunnerTask { bad := task; bad.Workspace = "runs/foreign/workspace"; return bad }(),
	} {
		if err := f.runners.PutRunnerTask(bad); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
			t.Fatalf("stale or misplaced child task was accepted: %v", err)
		}
	}
	if err := f.runners.PutRunnerTask(task); err != nil {
		t.Fatal(err)
	}
	grandchild, created, err := worker.CreateOrAttachChildRun(f.ctx, proposedNestedRun(child, "join", grandWorkflow), child.OwnerInstanceID, child.Generation, 1)
	if err != nil || !created || grandchild.ExecutionContext.WorkspaceRunID != root.ID || grandchild.ExecutionContext.ParentRunID != child.ID ||
		grandchild.ExecutionContext.ExecutionRunnerID != runnerID {
		t.Fatalf("grandchild did not inherit the ultimate root checkout: %+v %t %v", grandchild.ExecutionContext, created, err)
	}
	if _, err := api.RequestRunPause(root.ID); err != nil {
		t.Fatal(err)
	}
	if err := worker.TryAcquireRunLease(grandchild.ID, "grandchild-worker", 0, time.Minute); !errors.Is(err, runstore.ErrRunTargetUnavailable) {
		t.Fatalf("a paused root started its unleased grandchild: %v", err)
	}
	if now, _ := api.RunState(grandchild.ID); now.Status != "running" || now.Generation != 0 {
		t.Fatal("temporary root pause cancelled its durable child")
	}
	if _, err := api.RequestRunCancel(root.ID); err != nil {
		t.Fatal(err)
	}
	if err := worker.TryAcquireRunLease(grandchild.ID, "grandchild-worker", 0, time.Minute); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("cancelled ancestor started the detached grandchild: %v", err)
	}
	if now, _ := api.RunState(grandchild.ID); now.Status != "cancelled" || now.Generation != 0 {
		t.Fatal("obsolete, never-started grandchild was not cancelled durably")
	}
	root, _ = api.RunState(root.ID)
	root.Status, root.Nodes["call"].Status = "cancelled", "cancelled"
	if err := api.PutRun(root); err != nil {
		t.Fatal(err)
	}
	if ok, err := api.ClaimRunWorkspaceCleanup(root.ID, time.Now()); err != nil || ok {
		t.Fatalf("root cleanup removed a workspace with a live child: %t %v", ok, err)
	}
	child, _ = worker.RunState(child.ID)
	child.Status, child.Nodes["join"].Status, child.Nodes["worker"].Status = "cancelled", "cancelled", "cancelled"
	if err := worker.PutRun(child); err != nil {
		t.Fatal(err)
	}
	if err := worker.DeleteRun(child.ID); err != nil {
		t.Fatal(err)
	}
	if ok, err := worker.ClaimRunWorkspaceCleanup(root.ID, time.Now()); err != nil || ok {
		t.Fatalf("retired child Runner task lost durable workspace protection: %t %v", ok, err)
	}
	if err := api.DeleteRun(root.ID); !errors.Is(err, runstore.ErrWorkspaceInUse) {
		t.Fatalf("root deletion bypassed outstanding child Runner task: %v", err)
	}
	now := time.Now().UTC()
	leased := mustClaimMongoRunnerTask(t, f.runners, runnerID, task.Provider, task.ID, now)
	if err := f.runners.CompleteRunnerTask(task.ID, runnerID, leased.Attempt, domain.RunnerTaskCanceled, nil, "", "", nil, nil, now); err != nil {
		t.Fatal(err)
	}
	if ok, err := worker.ClaimRunWorkspaceCleanup(root.ID, time.Now()); err != nil || !ok {
		t.Fatalf("workspace did not become reclaimable once descendant work settled: %t %v", ok, err)
	}
}

func TestMongoNestedRunRequiresExplicitV17Upgrade(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 16
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	before, err := readHistory(ctx, db, plans)
	if err != nil || len(before) != prior {
		t.Fatalf("cannot verify prior catalog: %v", err)
	}
	if _, audit, err := OpenExecutionStores(ctx, db, nil); err == nil || audit.Version != prior || len(audit.Pending) != len(plans)-prior ||
		audit.Pending[0].Version != prior+1 || audit.Pending[0].SHA256 != plans[prior].record.SHA256 {
		t.Fatalf("the runtime accepted the old child catalog: %+v %v", audit, err)
	}
	if _, err := ApplyExecutionCatalog(ctx, db, false); err != nil {
		t.Fatal(err)
	}
	after, err := readHistory(ctx, db, plans)
	if err != nil || len(after) != len(plans) || !slices.Equal(before, after[:prior]) || after[prior].SHA256 != plans[prior].record.SHA256 || after[prior].AppliedAt.IsZero() {
		t.Fatalf("v17 audit failed to preserve prior records: %v", err)
	}
	children := db.Collection(runChildren)
	if index := physicalMongoExecutionIndex(t, ctx, children, "run_child_unique_identity"); !index.Lookup("unique").Boolean() {
		t.Fatal("child identity lacks its physical uniqueness constraint")
	}
	physicalMongoExecutionIndex(t, ctx, children, "run_children_by_workspace")
}

func newMongoNestedRunFixture(t *testing.T) (mongoFixedTargetFixture, *FixedTargetLifecycle, *FixedTargetLifecycle, domain.Run, *WorkflowsRepo) {
	t.Helper()
	f := newMongoFixedTargetFixture(t, nil)
	const owner, project, runnerID = int64(11), "nested-run-project", "nested-run-executor"
	f.project(t, project, owner)
	f.runner(t, runnerID, owner, 1)
	f.share(t, runnerID, owner, project)
	api := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	worker := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	catalog, err := OpenWorkflowsRepo(f.ctx, f.runs.db, WorkflowLookups{})
	if err != nil {
		t.Fatal(err)
	}
	const nodeID = "call"
	root := fixedTargetRun("nested-parent-run", project, runnerID, owner)
	root.WorkflowID = "nested-parent-workflow"
	root.WorkflowSnapshot = domain.WorkflowDefinition{ID: root.WorkflowID, ProjectID: project, SandboxProfileID: "frozen-native",
		SandboxSnapshot: &domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{ID: "frozen-native", Driver: domain.SandboxDriverNative}},
		Nodes:           []domain.WorkflowNode{{ID: nodeID, Name: "Call child", Type: "sop", SOPWorkflowID: "nested-child"}}}
	root.Nodes = map[string]*domain.NodeRun{nodeID: {NodeID: nodeID, Status: "running", Attempt: 1, StartedAt: root.CreatedAt}}
	root.ExecutionContext.RunID, root.ExecutionContext.TraceID = root.ID, root.ID
	root.ExecutionContext.RunnerWorkspaceLayout = domain.RunnerWorkspaceLayoutShared
	root.Repository = domain.RepositoryContext{RepositoryID: "frozen-checkout", CloneURL: "https://example.test/repo.git", BaseBranch: "main", WorkBranch: "feature/nested"}
	root, created, err := api.CreateDispatchedRunContext(f.ctx, root, fixtureDispatch(project, root.ID))
	if !created || err != nil || root.AdmissionState != "held" {
		t.Fatalf("cannot start root with its single Runner slot: %t %v", created, err)
	}
	return f, api, worker, root, catalog
}

func saveNestedWorkflow(t *testing.T, catalog *WorkflowsRepo, project, id string, nodes ...domain.WorkflowNode) domain.WorkflowDefinition {
	t.Helper()
	return saveMongoWorkflow(t, catalog, domain.WorkflowDefinition{ID: id, Name: id, ProjectID: project, AutoSelectSandbox: true, Nodes: nodes})
}

func proposedNestedRun(parent domain.Run, nodeID string, workflow domain.WorkflowDefinition) domain.Run {
	workspace := parent.ExecutionContext.WorkspaceRunID
	if workspace == "" {
		workspace = parent.ID
	}
	workflow.SandboxProfileID, workflow.SandboxSnapshot = parent.WorkflowSnapshot.SandboxProfileID, parent.WorkflowSnapshot.SandboxSnapshot
	run := domain.Run{ID: "temporary-child", WorkflowID: workflow.ID, WorkflowSnapshot: workflow, ExecutionContext: parent.ExecutionContext,
		Status: "running", Repository: parent.Repository, Repositories: parent.Repositories, Nodes: make(map[string]*domain.NodeRun),
		Events: []domain.RunEvent{{ID: "nested-start", Type: "run.started", RunID: "temporary-child", Timestamp: time.Now().UTC()}}}
	run.ExecutionContext.ParentRunID, run.ExecutionContext.ParentNodeID, run.ExecutionContext.WorkspaceRunID = parent.ID, nodeID, workspace
	for _, node := range workflow.Nodes {
		run.Nodes[node.ID] = &domain.NodeRun{NodeID: node.ID, Status: "pending"}
	}
	return run
}

func TestMongoNestedRunRecoveryCancelsDetachedWaitingChild(t *testing.T) {
	f, api, worker, root, catalog := newMongoNestedRunFixture(t)
	workflow := saveNestedWorkflow(t, catalog, root.ExecutionContext.ProjectID, "nested-child",
		domain.WorkflowNode{ID: "approval", Name: "Approval", Type: "approval"})
	child, fresh, err := api.CreateOrAttachChildRun(f.ctx, proposedNestedRun(root, "call", workflow), root.OwnerInstanceID, root.Generation, 1)
	if err != nil || !fresh {
		t.Fatalf("create child: %t %v", fresh, err)
	}
	if err := worker.TryAcquireRunLease(child.ID, "original-child-worker", 0, time.Minute); err != nil {
		t.Fatal(err)
	}
	child, _ = worker.RunState(child.ID)
	child.Status, child.Nodes["approval"].Status, child.Nodes["approval"].Attempt = "waiting", "waiting_approval", 1
	if err := worker.PutRun(child); err != nil {
		t.Fatal(err)
	}
	if err := worker.ReleaseRunLease(child.ID, child.OwnerInstanceID, child.Generation); err != nil {
		t.Fatal(err)
	}
	waiting, _ := api.RunState(child.ID)
	before, err := worker.RunsForRecovery()
	if err != nil || !slices.ContainsFunc(before, func(run domain.Run) bool {
		return run.ID == child.ID && !run.CancelRequested && run.Revision == waiting.Revision && run.Status == "waiting" && run.OwnerInstanceID == ""
	}) {
		t.Fatalf("attached waiting child was modified by recovery: %v", err)
	}
	root, _ = api.RunState(root.ID)
	root.Nodes["call"].ChildRunID = ""
	root.Nodes["call"].Attempt++
	if err := api.PutRun(root); err != nil {
		t.Fatal(err)
	}
	after, err := worker.RunsForRecovery()
	if err != nil || !slices.ContainsFunc(after, func(run domain.Run) bool {
		return run.ID == child.ID && run.CancelRequested && run.Status == "waiting" && run.OwnerInstanceID == "" && run.Generation == waiting.Generation
	}) {
		t.Fatalf("detached waiting child did not enter normal cancellation recovery: %v", err)
	}
	if err := worker.TryAcquireRunLease(child.ID, "recovery-child-worker", waiting.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	current, ok := api.RunState(child.ID)
	if !ok || !current.CancelRequested || current.Status != "waiting" || current.Generation != waiting.Generation+1 ||
		current.Nodes["approval"].Status != "waiting_approval" {
		t.Fatal("cancellation lease restarted or changed the waiting child's graph")
	}
}
