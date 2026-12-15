// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	fixtureReworkGate   = "check"
	fixtureReworkTarget = "build"
)

func TestMongoGateRejectionRequiresOriginalHeldWorkspace(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const project, runner = "root-rework-project", "root-rework-runner"
	const owner int64 = 61
	f.project(t, project, owner)
	f.runner(t, runner, owner, 2)
	f.share(t, runner, owner, project)
	api := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	rejection := fixtureGateRejection(owner)
	for _, obstruction := range []string{"cleaned", "released"} {
		t.Run(obstruction, func(t *testing.T) {
			proposed := fixedTargetRun(obstruction+"-workspace", project, runner, owner)
			proposed.WorkflowSnapshot = gateReworkWorkflow(project, proposed.WorkflowID)
			run, created, err := api.CreateDispatchedRunContext(f.ctx, proposed, fixtureDispatch(project, proposed.ID))
			if err != nil || !created {
				t.Fatalf("create root: %t %v", created, err)
			}
			before := placeFixtureRunAtReworkGate(t, api, run)
			if !rejection.Matches(before, before.Nodes[fixtureReworkGate]) {
				t.Fatalf("fixture root does not have a usable waiting workspace: %+v", before)
			}
			// These authorities may be updated independently of the graph.
			// Keep the observed decision revision current to exercise the store's guard.
			_, err = f.runs.mutateRun(before.ID, func(ctx context.Context, locked runSnapshot, current domain.Run) (domain.Run, error) {
				if obstruction == "cleaned" {
					return current, f.runs.markWorkspaceCleaned(ctx, current, locked.LeaseState.LeaseReadAt)
				}
				current.AdmissionState = "released"
				return current, f.runs.writeSnapshot(ctx, current, bson.D{})
			})
			if err != nil {
				t.Fatal(err)
			}
			lockState, ok := api.RunState(before.ID)
			if !ok || lockState.Revision != before.Revision || rejection.Matches(lockState, lockState.Nodes[fixtureReworkGate]) {
				t.Fatalf("unavailable pinned workspace still advertises rework: %+v", lockState)
			}
			assertFixtureGateRejectionDenied(t, api, before, rejection)
		})
	}
}

func TestMongoGateRejectionDoesNotUseParentAdmission(t *testing.T) {
	f, api, worker, root, catalog := newMongoNestedRunFixture(t)
	definition := gateReworkWorkflow(root.ExecutionContext.ProjectID, "nested-child")
	definition = saveMongoWorkflow(t, catalog, definition)
	child, created, err := worker.CreateOrAttachChildRun(f.ctx, proposedNestedRun(root, "call", definition), root.OwnerInstanceID, root.Generation, 1)
	if err != nil || !created {
		t.Fatalf("create child: %t %v", created, err)
	}
	if err := worker.TryAcquireRunLease(child.ID, "child-rework-worker", child.Generation, operationTimeout); err != nil {
		t.Fatal(err)
	}
	child, _ = worker.RunState(child.ID)
	waiting := placeFixtureRunAtReworkGate(t, worker, child)
	if waiting.ExecutionContext.ParentRunID != root.ID || waiting.ExecutionContext.WorkspaceRunID != root.ID {
		t.Fatal("fixture did not persist a real child with inherited workspace")
	}
	rejection := fixtureGateRejection(root.ExecutionContext.ResponsibleUserID)
	if rejection.Matches(waiting, waiting.Nodes[fixtureReworkGate]) {
		t.Fatal("dependent child should not advertise independent rework")
	}
	assertFixtureGateRejectionDenied(t, api, waiting, rejection)
	unchanged, ok := api.RunState(root.ID)
	if !ok || unchanged.AdmissionState != "held" || unchanged.Nodes["call"].ChildRunID != waiting.ID {
		t.Fatal("rejected child command changed its parent's slot or canonical child link")
	}
}

func gateReworkWorkflow(project, id string) domain.WorkflowDefinition {
	return domain.WorkflowDefinition{ID: id, Name: id, ProjectID: project, AutoSelectSandbox: true,
		Nodes: []domain.WorkflowNode{
			{ID: fixtureReworkTarget, Name: "Build", Type: "script", Script: "true"},
			{ID: fixtureReworkGate, Name: "Check", Type: "approval", RejectTo: fixtureReworkTarget},
		},
		Edges: []domain.WorkflowEdge{{ID: "build-check", Source: fixtureReworkTarget, Target: fixtureReworkGate, When: "success"}},
	}
}

func fixtureGateRejection(actor int64) runstore.GateRejection {
	return runstore.GateRejection{ActorID: actor, NodeID: fixtureReworkGate, TargetID: fixtureReworkTarget,
		Expected: domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}}
}

func placeFixtureRunAtReworkGate(t *testing.T, store *FixedTargetLifecycle, run domain.Run) domain.Run {
	t.Helper()
	run.Status = "waiting"
	run.Nodes[fixtureReworkTarget].Status = "succeeded"
	run.Nodes[fixtureReworkGate].Status, run.Nodes[fixtureReworkGate].Attempt = "waiting_approval", 1
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	if err := store.ReleaseRunLease(run.ID, run.OwnerInstanceID, run.Generation); err != nil {
		t.Fatal(err)
	}
	persisted, ok := store.RunState(run.ID)
	if !ok {
		t.Fatalf("cannot read waiting fixture %s", run.ID)
	}
	return persisted
}

func assertFixtureGateRejectionDenied(t *testing.T, api *FixedTargetLifecycle, before domain.Run, rejection runstore.GateRejection) {
	t.Helper()
	proposed := before
	proposed.Status = "running"
	if err := api.PutGateRejectionAtRevision(proposed, before.Revision, rejection); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("unavailable workspace did not reject the original waiting attempt: %v", err)
	}
	after, ok := api.RunState(before.ID)
	if !ok || after.Revision != before.Revision || after.Status != "waiting" ||
		after.Nodes[fixtureReworkGate].Status != "waiting_approval" || len(after.Events) != len(before.Events) {
		t.Fatalf("denied rejection changed the waiting decision: %+v", after)
	}
}
