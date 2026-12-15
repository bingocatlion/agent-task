// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"agentflow/internal/runstore"
)

func TestMongoExecutionRunLease(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	policy := fixturePolicy(runstore.PlatformAdmissionBucketKey, 5)
	const runID, project, oldOwner = "lease-fixture", "p-lease", "execution-instance"
	dispatch := fixtureDispatch(project, runID)
	run := fixtureRun(project, runID)
	run.WorkspaceCleanedAt = time.Now().UTC().Add(-time.Minute)
	stored, created, err := repo.createDispatchedRunWithPolicy(ctx, run, dispatch, policy)
	if err != nil || !created {
		t.Fatalf("seed lease: %v %v", created, err)
	}
	if err := repo.TryAcquireRunLease(runID, "another-host", 1, time.Minute); !errors.Is(err, runstore.ErrRunLeaseHeld) {
		t.Fatalf("active lease did not fence another owner: %v", err)
	}
	if err := repo.RenewRunLease(runID, oldOwner, 1, 2*time.Minute); err != nil {
		t.Fatal(err)
	}
	renewed, err := repo.RunForDispatch(project, runID, "")
	if err != nil || !renewed.LeaseUntil.After(stored.LeaseUntil) {
		t.Fatalf("read renewed lease: %v %v", renewed.LeaseUntil, err)
	}
	if bound, err := repo.BindRunWorkspace(runID, oldOwner, 1, "host-a", "/first"); !bound || err != nil {
		t.Fatalf("bind original owner: %v %v", bound, err)
	}
	if bound, err := repo.BindRunWorkspace(runID, oldOwner, 1, "host-a", "/first"); bound || err != nil {
		t.Fatalf("idempotent bind: %v %v", bound, err)
	}
	if bound, err := repo.BindRunWorkspace(runID, oldOwner, 1, "host-a", "/other"); bound || !errors.Is(err, runstore.ErrRunWorkspaceBound) {
		t.Fatalf("owner overwrote existing bind: %v %v", bound, err)
	}
	if err := repo.ReleaseRunLease(runID, oldOwner, 1); err != nil {
		t.Fatal(err)
	}
	if err := repo.TryAcquireRunLease(runID, "host-b", 1, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := repo.RebindRunWorkspace(runID, oldOwner, 1, "host-a", "/old-write"); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("old owner rebound: %v", err)
	}
	if err := repo.RenewRunLease(runID, oldOwner, 1, time.Minute); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("old owner renewed: %v", err)
	}
	if err := repo.ReleaseRunLease(runID, oldOwner, 1); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("old owner released replacement: %v", err)
	}
	if err := repo.ActivateRunWorkspace(runID, oldOwner, 1); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("old owner activated workspace: %v", err)
	}
	if err := repo.RebindRunWorkspace(runID, "host-b", 2, "host-b", "/second"); err != nil {
		t.Fatal(err)
	}
	if err := repo.ActivateRunWorkspace(runID, "host-b", 2); err != nil {
		t.Fatal(err)
	}
	state, err := repo.RunForDispatch(project, runID, "")
	if err != nil || state.OwnerInstanceID != "host-b" || state.Generation != 2 ||
		state.WorkspaceHost != "host-b" || state.WorkspaceRoot != "/second" || !state.WorkspaceCleanedAt.IsZero() || state.Revision != stored.Revision {
		t.Fatalf("invalid takeover projection: owner=%s generation=%d workspace=%s clean=%v revision=%d err=%v",
			state.OwnerInstanceID, state.Generation, state.WorkspaceRoot, state.WorkspaceCleanedAt, state.Revision, err)
	}
}

func TestMongoExecutionExpiredLeaseHasOneSuccessor(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	const id, project = "expiry-fixture", "p-expiry"
	run := fixtureRun(project, id)
	run.LeaseUntil = time.Now().UTC().Add(-time.Minute)
	if _, _, err := repo.createDispatchedRunWithPolicy(ctx, run, fixtureDispatch(project, id), fixturePolicy("platform", 1)); err != nil {
		t.Fatal(err)
	}
	if err := repo.RenewRunLease(id, run.OwnerInstanceID, run.Generation, time.Minute); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("expired lease renewed: %v", err)
	}
	if _, err := repo.BindRunWorkspace(id, run.OwnerInstanceID, run.Generation, "expired-host", "/stale"); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("expired owner bound workspace: %v", err)
	}
	if err := repo.RebindRunWorkspace(id, run.OwnerInstanceID, run.Generation, "expired-host", "/stale"); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("expired owner rebound workspace: %v", err)
	}
	if err := repo.ActivateRunWorkspace(id, run.OwnerInstanceID, run.Generation); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("expired owner activated workspace: %v", err)
	}
	start := make(chan struct{})
	successes := make(chan string, 16)
	var attempts sync.WaitGroup
	for i := range 16 {
		attempts.Go(func() {
			<-start
			owner := fmt.Sprintf("replacement-%d", i)
			err := repo.TryAcquireRunLease(id, owner, run.Generation, time.Minute)
			if err == nil {
				successes <- owner
			} else if !errors.Is(err, runstore.ErrRunLeaseHeld) {
				t.Errorf("take over expired lease: %v", err)
			}
		})
	}
	close(start)
	attempts.Wait()
	if n := len(successes); n != 1 {
		t.Fatalf("expired lease had %d successors", n)
	}
	state, err := repo.RunForDispatch(project, id, "")
	if err != nil || state.OwnerInstanceID != <-successes || state.Generation != 2 {
		t.Fatalf("unexpected lease owner %q or generation %d: %v", state.OwnerInstanceID, state.Generation, err)
	}
}
