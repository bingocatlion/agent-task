// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

func TestMongoWaitingHumanDecisionAcceptsSameGenerationAfterWorkerRelease(t *testing.T) {
	f := newMongoFixedTargetFixture(t, nil)
	const project, target = "wait-released-project", "wait-released-runner"
	const owner = int64(61)
	f.project(t, project, owner)
	f.runner(t, target, owner, 3)
	f.share(t, target, owner, project)
	api := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	worker := openFixedAdmissionTestStore(t, f.runs.db, FixedTargetSettings{})
	setupWaiting := func(id string) domain.Run {
		t.Helper()
		run := f.create(t, id, project, target, owner, FixedTargetSettings{}, "running")
		run.Status, run.Nodes["check"].Status, run.Nodes["check"].Attempt = "waiting", "waiting_approval", 1
		if err := worker.PutRun(run); err != nil {
			t.Fatal(err)
		}
		run, ok := api.RunState(run.ID)
		if !ok || run.OwnerInstanceID == "" || run.Status != "waiting" {
			t.Fatal("fixture did not publish a waiting graph while still owned")
		}
		return run
	}
	approve := func(run domain.Run) domain.Run {
		node := *run.Nodes["check"]
		node.Status, node.Approval = "succeeded", &domain.NodeApproval{UserID: owner, Attempt: node.Attempt}
		run.Nodes = map[string]*domain.NodeRun{"build": run.Nodes["build"], "check": &node}
		run.Status = "running"
		return run
	}
	original := setupWaiting("wait-owner-release")
	proposed := approve(original)
	if err := worker.ReleaseRunLease(original.ID, original.OwnerInstanceID, original.Generation); err != nil {
		t.Fatal(err)
	}
	if err := worker.PutRun(proposed); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("a stale worker write bypassed the released lease: %v", err)
	}
	if err := api.PutRunAtRevision(proposed, original.Revision); err != nil {
		t.Fatalf("same waiting revision and generation did not accept human approval after release: %v", err)
	}
	accepted, ok := api.RunState(original.ID)
	if !ok || accepted.Revision != original.Revision+1 || accepted.Generation != original.Generation || accepted.OwnerInstanceID != "" ||
		!accepted.LeaseUntil.IsZero() || accepted.Nodes["check"].Approval == nil || accepted.Nodes["check"].Approval.UserID != owner {
		t.Fatal("human approval restored the prior lease or did not commit on the same graph")
	}
	if err := api.PutRunAtRevision(proposed, original.Revision); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("old graph revision rewrote a committed approval: %v", err)
	}

	newer := setupWaiting("wait-owner-generation")
	if err := worker.ReleaseRunLease(newer.ID, newer.OwnerInstanceID, newer.Generation); err != nil {
		t.Fatal(err)
	}
	if err := worker.TryAcquireRunLease(newer.ID, "new-worker", newer.Generation, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := worker.ReleaseRunLease(newer.ID, "new-worker", newer.Generation+1); err != nil {
		t.Fatal(err)
	}
	if err := api.PutRunAtRevision(approve(newer), newer.Revision); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("unchanged graph revision bypassed a newer released generation: %v", err)
	}

	cancelling := setupWaiting("wait-owner-cancelling")
	if _, err := worker.RequestRunCancel(cancelling.ID); err != nil {
		t.Fatal(err)
	}
	cancelling, _ = api.RunState(cancelling.ID)
	if err := worker.ReleaseRunLease(cancelling.ID, cancelling.OwnerInstanceID, cancelling.Generation); err != nil {
		t.Fatal(err)
	}
	if err := api.PutRunAtRevision(approve(cancelling), cancelling.Revision); !errors.Is(err, runstore.ErrRunCancelPending) {
		t.Fatalf("an approval overrode a current cancellation request: %v", err)
	}
}
