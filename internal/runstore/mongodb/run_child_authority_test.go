// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoChildReceiptFencesRecoveryWithLaterNodeAttempt(t *testing.T) {
	f, api, worker, parent, catalog := newMongoNestedRunFixture(t)
	const nodeID = "call"
	workflow := saveNestedWorkflow(t, catalog, parent.ExecutionContext.ProjectID, "nested-child",
		domain.WorkflowNode{ID: "review", Name: "Review", Type: "approval"})
	proposed := proposedNestedRun(parent, nodeID, workflow)
	child, created, err := api.CreateOrAttachChildRun(f.ctx, proposed, parent.OwnerInstanceID, parent.Generation, 1)
	if err != nil || !created {
		t.Fatalf("publish child: %t %v", created, err)
	}
	parent, _ = api.RunState(parent.ID)
	parent.Nodes[nodeID].Attempt++
	if err := api.PutRun(parent); err != nil {
		t.Fatal(err)
	}
	if err := catalog.DeleteWorkflow(workflow.ID); err != nil {
		t.Fatal(err)
	}
	read := func(owner string, attempt int) (domain.Run, error) {
		return worker.ReadAttachedChildRun(f.ctx, parent.ID, nodeID, child.ID, owner, parent.Generation, attempt)
	}
	if recovered, err := read(parent.OwnerInstanceID, 2); err != nil || recovered.ID != child.ID {
		t.Fatalf("the later parent execution could not follow its canonical original child: %q %v", recovered.ID, err)
	}
	if _, err := read(parent.OwnerInstanceID, 1); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("a stale parent execution read the current child as its own: %v", err)
	}
	if _, err := read("stale-parent-worker", 2); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("a worker without the parent lease read the attached child: %v", err)
	}
	if replay, fresh, err := worker.CreateOrAttachChildRun(f.ctx, proposed, parent.OwnerInstanceID, parent.Generation, 2); err != nil || fresh || replay.ID != child.ID {
		t.Fatalf("a later canonical reattach did not preserve the original receipt and Run: %q %t %v", replay.ID, fresh, err)
	}
	snapshots := f.runs.db.Collection(runSnapshots)
	setPhysicalParent := func(physicalParent string) {
		t.Helper()
		if result, err := snapshots.UpdateOne(f.ctx, idFilter(child.ID), setFields(bson.D{{Key: "parent_run_id", Value: physicalParent}})); err != nil || result.ModifiedCount != 1 {
			t.Fatalf("replace the disposable child's projected parent: %v", err)
		}
	}
	setPhysicalParent("foreign-parent")
	if _, err := read(parent.OwnerInstanceID, 2); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("Worker reattachment ignored divergent physical child lineage: %v", err)
	}
	if err := worker.TryAcquireRunLease(child.ID, "child-worker", 0, time.Minute); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("Worker claim ignored divergent physical child lineage: %v", err)
	}
	setPhysicalParent(parent.ID)
	receipts := f.runs.db.Collection(runChildren)
	if result, err := receipts.UpdateOne(f.ctx, bson.D{{Key: "child_run_id", Value: child.ID}},
		setFields(bson.D{{Key: "workspace_run_id", Value: "foreign-checkout"}})); err != nil || result.ModifiedCount != 1 {
		t.Fatalf("replace the disposable child's receipt workspace: %v", err)
	}
	if _, err := read(parent.OwnerInstanceID, 2); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("Worker reattachment trusted a receipt bound to a foreign checkout: %v", err)
	}
	if replay, fresh, err := worker.CreateOrAttachChildRun(f.ctx, proposed, parent.OwnerInstanceID, parent.Generation, 2); replay.ID != "" || fresh ||
		!errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("create-or-attach trusted a receipt bound to a foreign checkout: %q %t %v", replay.ID, fresh, err)
	}
	requireCount(t, f.ctx, receipts, bson.D{}, 1)
}

func TestMongoChildClaimRequiresAncestorNativeReceipt(t *testing.T) {
	f, api, worker, root, catalog := newMongoNestedRunFixture(t)
	project := root.ExecutionContext.ProjectID
	parentFlow := saveNestedWorkflow(t, catalog, project, "nested-child",
		domain.WorkflowNode{ID: "call", Name: "Call", Type: "sop", SOPWorkflowID: "nested-grandchild"},
		domain.WorkflowNode{ID: "worker", Name: "Work", Type: "approval"})
	childFlow := saveNestedWorkflow(t, catalog, project, "nested-grandchild",
		domain.WorkflowNode{ID: "review", Name: "Review", Type: "approval"})
	parent, created, err := api.CreateOrAttachChildRun(f.ctx, proposedNestedRun(root, "call", parentFlow), root.OwnerInstanceID, root.Generation, 1)
	if err != nil || !created {
		t.Fatalf("publish middle child: %t %v", created, err)
	}
	if err := worker.TryAcquireRunLease(parent.ID, "middle-worker", 0, time.Minute); err != nil {
		t.Fatal(err)
	}
	parent, _ = worker.RunState(parent.ID)
	parent.Nodes["call"].Status, parent.Nodes["call"].Attempt = "running", 1
	parent.Nodes["worker"].Status, parent.Nodes["worker"].Attempt = "running", 1
	if err := worker.PutRun(parent); err != nil {
		t.Fatal(err)
	}
	child, created, err := worker.CreateOrAttachChildRun(f.ctx, proposedNestedRun(parent, "call", childFlow), parent.OwnerInstanceID, parent.Generation, 1)
	if err != nil || !created {
		t.Fatalf("publish grandchild: %t %v", created, err)
	}
	if result, err := f.runs.db.Collection(runChildren).DeleteOne(f.ctx, bson.D{{Key: "child_run_id", Value: parent.ID}}); err != nil || result.DeletedCount != 1 {
		t.Fatalf("remove the middle child's authority from the isolated fixture: %v", err)
	}
	if _, err := worker.ReadAttachedChildRun(f.ctx, parent.ID, "call", child.ID, parent.OwnerInstanceID, parent.Generation, 1); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("Worker reattachment skipped an ancestor's missing receipt: %v", err)
	}
	task := domain.RunnerTask{ID: "nested-unpublished-authority-task", RunID: parent.ID, NodeID: "worker",
		RunnerID: root.ExecutionContext.ExecutionRunnerID, Provider: "terminal", Workspace: "runs/" + root.ID + "/workspace",
		Invocation: &domain.RunnerInvocation{RunID: parent.ID, NodeID: "worker"}, ExecutionLeaseOwner: parent.OwnerInstanceID,
		ExecutionLeaseGeneration: parent.Generation, ExecutionNodeAttempt: 1}
	if err := f.runners.PutRunnerTask(task); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("an existing child lease published Runner work after losing its receipt: %v", err)
	}
	if err := worker.TryAcquireRunLease(child.ID, "grandchild-worker", 0, time.Minute); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("grandchild acquired a lease despite an ancestor's missing receipt: %v", err)
	}
	if observed, ok := api.RunState(child.ID); !ok || observed.Status != "cancelled" || observed.Generation != 0 || observed.OwnerInstanceID != "" {
		t.Fatal("the unstarted grandchild escaped cancellation or published a worker lease")
	}
}

func TestMongoFixedWorkerRejectsLegacyChildClaim(t *testing.T) {
	f, api, worker, root, catalog := newMongoNestedRunFixture(t)
	workflow := saveNestedWorkflow(t, catalog, root.ExecutionContext.ProjectID, "nested-child",
		domain.WorkflowNode{ID: "review", Name: "Review", Type: "approval"})
	proposed := proposedNestedRun(root, "call", workflow)
	historic := initializeStoredChild(proposed, root, childAttemptKey{ParentID: root.ID, NodeID: "call", Attempt: 1}, time.Now().UTC().Truncate(time.Millisecond))
	const childID = "original-mysql-child"
	historic.ID, historic.ExecutionContext.RunID = childID, childID
	historic.Events[0].RunID = childID
	if err := f.runs.insertChildProjection(f.ctx, historic); err != nil {
		t.Fatal(err)
	}
	if observed, ok := api.RunState(childID); !ok || observed.ExecutionContext.ParentRunID != root.ID || observed.ID != childID {
		t.Fatal("the fixture did not retain the linked historic Run identity")
	}
	if err := worker.TryAcquireRunLease(childID, "legacy-worker", 0, time.Minute); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("a non-native linked child entered the root Worker claim path: %v", err)
	}
	if observed, ok := api.RunState(childID); !ok || observed.Generation != 0 || observed.OwnerInstanceID != "" {
		t.Fatal("the archived lineage acquired a native Worker lease")
	}
}
