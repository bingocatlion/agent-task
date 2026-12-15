// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func testFixedWorkerCoordinator(t *testing.T) (coordinatorFixture, *FixedWorkerClaims, *FixedWorkerClaims) {
	t.Helper()
	f := testFixedAdmissionCoordinator(t)
	first, err := OpenFixedWorkerClaims(f.first)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := OpenFixedWorkerClaims(f.peer)
	if err != nil {
		t.Fatal(err)
	}
	return f, first, peer
}

func testWorkerClaimGuard(t *testing.T, runID string, epoch int64) WorkerClaimGuard {
	t.Helper()
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	return WorkerClaimGuard{RunID: runID, Epoch: epoch, OperationID: op}
}

func workerHeldTicket(t *testing.T, f coordinatorFixture, run domain.Run) FixedAdmissionTicket {
	t.Helper()
	changed, err := f.first.PromoteRunner(f.ctx, coordinatorRunner)
	if err != nil || !slices.Equal(changed.Promoted, []string{run.ID}) {
		t.Fatalf("could not hold the proposed Runner slot: %+v %v", changed, err)
	}
	return f.ticket(t, run, FixedAdmissionHeld)
}

func holdPreparedWorkerAuthority(t *testing.T, f coordinatorFixture, w *FixedWorkerClaims,
	held FixedAdmissionTicket, worker string, guard WorkerClaimGuard, window time.Duration,
) time.Time {
	t.Helper()
	runs := w.admission.runs
	claim, err := runs.PrepareFixedWorkerClaim(f.ctx, held, worker, guard, window)
	if err != nil || claim.State != FixedWorkerClaimPrepared {
		t.Fatalf("worker preparation was not durably accepted: %+v %v", claim, err)
	}
	current, found, err := runs.ReadFixedRunAdmission(f.ctx, held.RunID)
	if err != nil || !found {
		t.Fatalf("read held run for current authority: %t %v", found, err)
	}
	if err := w.guards.AcquireProject(f.ctx, guard, coordinatorProject, current.Run.ExecutionContext.ResponsibleUserID, f.owner); err != nil {
		t.Fatal(err)
	}
	until, err := w.guards.AcquireRunner(f.ctx, guard, current.Run, f.owner)
	if err != nil {
		t.Fatal(err)
	}
	return until
}

func TestScyllaExecutionFixedWorkerCoordinatorOneLeaseAndExactReplay(t *testing.T) {
	f, first, peer := testFixedWorkerCoordinator(t)
	run := f.submit(t, "worker-coordinator-single-lease", f.actor)
	tail := f.submit(t, "worker-coordinator-queued-tail", f.actor)
	held := workerHeldTicket(t, f, run)
	page, cursor, err := peer.ListHeld(f.ctx, coordinatorRunner, 0, 1)
	if err != nil || !slices.Equal(page, []FixedAdmissionTicket{held}) || cursor != held.Sequence {
		t.Fatalf("first page did not return the exact held ticket: %+v %d %v", page, cursor, err)
	}
	page, cursor, err = first.ListHeld(f.ctx, coordinatorRunner, cursor, 1)
	if err != nil || len(page) != 0 || cursor != held.Sequence {
		t.Fatalf("a queued ticket was visible to the Worker: %+v %d %v", page, cursor, err)
	}
	type outcome struct {
		claim FixedWorkerClaim
		err   error
	}
	result := make(chan outcome, 2)
	start := make(chan struct{})
	for i, coordinator := range []*FixedWorkerClaims{first, peer} {
		guard := testWorkerClaimGuard(t, run.ID, 1)
		worker := fmt.Sprintf("worker-%d", i)
		go func() {
			<-start
			claim, err := coordinator.Claim(f.ctx, held, worker, guard, 15*time.Second, time.Minute)
			result <- outcome{claim, err}
		}()
	}
	close(start)
	var winner FixedWorkerClaim
	for range 2 {
		value := <-result
		if value.err == nil {
			if winner.Live || !value.claim.Live || value.claim.Generation != 1 || value.claim.Ticket != held {
				t.Fatalf("more than one Worker's lease, or wrong authority: %+v", value.claim)
			}
			winner = value.claim
		} else if !errors.Is(value.err, ErrFixedWorkerClaimConflict) {
			t.Fatalf("unexpected concurrent claim result: %v", value.err)
		}
	}
	if !winner.Live {
		t.Fatal("no Worker won the original reservation")
	}
	if err := f.peer.runners.SetRunnerSharedProjects(coordinatorRunner, f.owner, nil); err != nil {
		t.Fatal(err)
	}
	replay, err := peer.Claim(f.ctx, held, winner.WorkerID, winner.Guard, 15*time.Second, time.Minute)
	if err != nil || replay != winner {
		t.Fatalf("later revocation invalidated or replayed an already issued operation: %+v %v", replay, err)
	}
	if err := f.peer.runs.ReleaseRunLease(run.ID, winner.WorkerID, 1); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("legacy release changed the scoped Worker lease: %v", err)
	}
	if _, err := peer.ValidateLease(f.ctx, winner.Guard, winner.WorkerID, 1); err != nil {
		t.Fatalf("rejected legacy release altered the original lease: %v", err)
	}
	if _, err := peer.ValidateLease(f.ctx, winner.Guard, winner.WorkerID, 0); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("old Worker generation could use the lease: %v", err)
	}
	if _, err := f.first.CancelUnstarted(f.ctx, run.ID); err == nil {
		t.Fatal("granted run was released as an unstarted run")
	}
	f.ticket(t, run, FixedAdmissionHeld)
	f.ticket(t, tail, FixedAdmissionQueued)
}

func TestScyllaExecutionFixedWorkerCoordinatorRevocationBeforeGrant(t *testing.T) {
	f, first, peer := testFixedWorkerCoordinator(t)
	run := f.submit(t, "worker-revoked-before-grant", f.actor)
	tail := f.submit(t, "worker-successor-after-denial", f.owner)
	held := workerHeldTicket(t, f, run)
	guard := testWorkerClaimGuard(t, run.ID, 1)
	holdPreparedWorkerAuthority(t, f, first, held, "revoked-worker", guard, 20*time.Second)
	project, found, err := f.peer.runners.projects.ReadProject(f.ctx, coordinatorProject)
	if err != nil || !found {
		t.Fatalf("read current project before demotion: %t %v", found, err)
	}
	for i := range project.Members {
		if project.Members[i].UserID == f.actor {
			project.Members[i].Role = domain.ProjectRoleViewer
		}
	}
	if err := f.peer.runners.projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	if claim, ok, err := f.first.runs.ReadFixedWorkerClaim(f.ctx, guard); err != nil || !ok ||
		claim.State != FixedWorkerClaimAborted || claim.Live {
		t.Fatalf("project revocation did not abort the exact prepared Worker: %+v %t %v", claim, ok, err)
	}
	if _, err := first.Claim(f.ctx, held, "revoked-worker", guard, 15*time.Second, time.Minute); !errors.Is(err, ErrFixedWorkerClaimConflict) {
		t.Fatalf("aborted scope regained a lease: %v", err)
	}
	retry := testWorkerClaimGuard(t, run.ID, 2)
	if _, err := peer.Claim(f.ctx, held, "later-worker", retry, 15*time.Second, time.Minute); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("read-only actor could advance the old held run: %v", err)
	}
	f.state(t, run.ID, FixedAdmissionReleased, "cancelled")
	tailHeld := workerHeldTicket(t, f, tail)
	page, _, err := first.ListHeld(f.ctx, coordinatorRunner, 0, 16)
	if err != nil || !slices.Equal(page, []FixedAdmissionTicket{tailHeld}) {
		t.Fatalf("released denial remained in Worker candidate page: %+v %v", page, err)
	}
}

func TestScyllaExecutionFixedWorkerCoordinatorExpiryAndLostGrant(t *testing.T) {
	f, first, peer := testFixedWorkerCoordinator(t)
	run := f.submit(t, "worker-abandoned-preparation", f.actor)
	held := workerHeldTicket(t, f, run)
	guard := testWorkerClaimGuard(t, run.ID, 1)
	holdPreparedWorkerAuthority(t, f, first, held, "abandoned-worker", guard, 2*time.Second)
	if recovered, err := peer.Recover(f.ctx, held); err != nil || recovered {
		t.Fatalf("a healthy claim was aborted by recovery: %t %v", recovered, err)
	}
	timer := time.NewTimer(8 * time.Second)
	defer timer.Stop()
	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
	for {
		recovered, err := peer.Recover(f.ctx, held)
		if err != nil {
			t.Fatal(err)
		}
		if recovered {
			break
		}
		select {
		case <-poll.C:
		case <-timer.C:
			t.Fatal("abandoned claim did not reach its database-clock deadline")
		case <-f.ctx.Done():
			t.Fatal(f.ctx.Err())
		}
	}
	next := testWorkerClaimGuard(t, run.ID, 2)
	until := holdPreparedWorkerAuthority(t, f, peer, held, "replacement-worker", next, 20*time.Second)
	granted, err := f.peer.runs.grantFixedWorkerClaim(f.ctx, next, time.Minute, until)
	if err != nil || !granted.Live {
		t.Fatalf("replacement grant did not reach the authority: %+v %v", granted, err)
	}
	// Simulate lost ACK and process exit after the Run LWT, with both
	// scope guards awaiting cleanup on the original decision.
	replay, err := first.Claim(f.ctx, held, "replacement-worker", next, 20*time.Second, time.Minute)
	if err != nil || replay != granted {
		t.Fatalf("peer could not recover the original grant and lease: %+v %v", replay, err)
	}
	if _, err := first.Claim(f.ctx, held, "abandoned-worker", guard, 15*time.Second, time.Minute); !errors.Is(err, ErrFixedWorkerClaimConflict) {
		t.Fatalf("superseded epoch reused the first-worker grant: %v", err)
	}
}
