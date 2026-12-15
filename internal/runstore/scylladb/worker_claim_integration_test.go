// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"testing"
	"time"

	"agentflow/internal/runstore"
)

func prepareWorkerClaimAdmission(t *testing.T, ctx context.Context, repo *RunsRepo, queue *FixedAdmissionQueue,
	key, runner string,
) FixedAdmissionTicket {
	t.Helper()
	_, run := prepareFixedTestRun(t, ctx, repo, key, runner)
	queued := enqueueFixedRunTest(t, ctx, queue, runner, run.ID)
	if _, err := repo.AttachFixedRunTicket(ctx, queued); err != nil {
		t.Fatal(err)
	}
	return reserveFixedRunTest(t, ctx, queue, queued)
}

func TestScyllaExecutionFixedWorkerClaimPublishesFirstLeaseOnce(t *testing.T) {
	ctx, writer, reader, queue := openFixedAdmissionRunPair(t)
	held := prepareWorkerClaimAdmission(t, ctx, writer, queue, "first-worker-lease", "run-worker-lease")
	guard := WorkerClaimGuard{RunID: held.RunID, OperationID: newFixedRunTestOp(t), Epoch: 1}
	const worker = "first-worker"
	if _, err := reader.PrepareFixedWorkerClaim(ctx, held, worker, guard, 30*time.Second); !errors.Is(err, ErrFixedWorkerClaimConflict) {
		t.Fatalf("first claim was prepared before the run verified its Held ticket: %v", err)
	}
	initial, err := writer.ConfirmFixedRunHeld(ctx, held)
	if err != nil {
		t.Fatal(err)
	}
	wrong := held
	wrong.OperationID = newFixedRunTestOp(t)
	if _, err := reader.PrepareFixedWorkerClaim(ctx, wrong, worker, guard, 30*time.Second); !errors.Is(err, ErrFixedWorkerClaimConflict) {
		t.Fatalf("unrecognized Held operation was accepted: %v", err)
	}
	prepared, err := writer.PrepareFixedWorkerClaim(ctx, held, worker, guard, 30*time.Second)
	if err != nil || prepared.State != FixedWorkerClaimPrepared || prepared.Live || prepared.Generation != 0 || !prepared.LeaseUntil.IsZero() {
		t.Fatalf("invalid prepared decision: %+v, %v", prepared, err)
	}
	if replay, err := reader.PrepareFixedWorkerClaim(ctx, held, worker, guard, 20*time.Second); err != nil || replay != prepared {
		t.Fatalf("same operation changed the persisted window: %+v, %v", replay, err)
	}
	if _, err := reader.PrepareFixedWorkerClaim(ctx, held, "other-worker", guard, time.Second); !errors.Is(err, ErrFixedWorkerClaimConflict) {
		t.Fatalf("another Worker was allowed to reuse the prepared operation: %v", err)
	}
	if _, err := reader.ValidateFixedWorkerLease(ctx, guard, worker, 1); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("uncommitted first lease was usable: %v", err)
	}
	if aborted, err := reader.RecoverExpiredWorkerClaim(ctx, guard); aborted || err != nil {
		t.Fatalf("recovery aborted a healthy preparation: %t, %v", aborted, err)
	}
	if withoutLease, err := reader.RunHeader(held.RunID); err != nil || withoutLease.Generation != 0 || withoutLease.OwnerInstanceID != "" {
		t.Fatalf("prepared decision leaked an owner: %+v, %v", withoutLease, err)
	}
	authority := prepared.Deadline.Add(-5 * time.Second)
	granted, err := writer.grantFixedWorkerClaim(ctx, guard, time.Minute, authority)
	if err != nil || !granted.Live || granted.State != FixedWorkerClaimGranted || granted.Generation != 1 ||
		granted.WorkerID != worker || !granted.Deadline.Equal(authority) {
		t.Fatalf("first lease and exact shortened decision did not commit: %+v, %v", granted, err)
	}
	if replay, err := reader.grantFixedWorkerClaim(ctx, guard, 2*time.Minute, authority); err != nil || replay != granted {
		t.Fatalf("grant acknowledgement replay extended the lease: %+v, %v", replay, err)
	}
	current, found, err := reader.ReadFixedWorkerClaim(ctx, guard)
	if err != nil || !found || current != granted {
		t.Fatalf("another connection could not recover the exact granted decision: %+v, %t, %v", current, found, err)
	}
	header, err := reader.RunHeader(held.RunID)
	if err != nil || header.OwnerInstanceID != worker || header.Generation != 1 || header.Revision != initial.Revision ||
		!header.LeaseUntil.Equal(granted.LeaseUntil) || header.Status != "running" {
		t.Fatalf("first lease changed the original graph or was missing from its header: %+v, %v", header, err)
	}
	if _, err := reader.ValidateFixedWorkerLease(ctx, guard, "other-worker", 1); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("different Worker obtained the live first lease: %v", err)
	}
	if _, err := reader.ValidateFixedWorkerLease(ctx, guard, worker, 2); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("different generation obtained the live first lease: %v", err)
	}
	if err := reader.TryAcquireRunLease(held.RunID, "legacy-worker", 1, time.Minute); !errors.Is(err, runstore.ErrRunCannotBeLeased) {
		t.Fatalf("generic lease path bypassed first claim: %v", err)
	}
	if _, err := reader.CancelUnstartedFixedRun(ctx, held, "raced first claim"); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("unstarted cancellation trampled the committed first lease: %v", err)
	}
	if err := reader.ResolveWorkerClaimGuard(ctx, guard); err != nil {
		t.Fatalf("protected mutation cannot resolve the immutable granted decision: %v", err)
	}
}

func TestScyllaExecutionFixedWorkerClaimAbortAndGrantShareOneDecision(t *testing.T) {
	ctx, writer, reader, queue := openFixedAdmissionRunPair(t)
	held := prepareWorkerClaimAdmission(t, ctx, writer, queue, "worker-abort-race", "run-worker-abort")
	if _, err := writer.ConfirmFixedRunHeld(ctx, held); err != nil {
		t.Fatal(err)
	}
	guard := WorkerClaimGuard{RunID: held.RunID, OperationID: newFixedRunTestOp(t), Epoch: 1}
	if _, err := writer.PrepareFixedWorkerClaim(ctx, held, "racing-worker", guard, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	begin := make(chan struct{})
	grantErr := make(chan error, 1)
	resolveErr := make(chan error, 1)
	go func() {
		<-begin
		_, err := writer.grantFixedWorkerClaim(ctx, guard, time.Minute, time.Time{})
		grantErr <- err
	}()
	go func() {
		<-begin
		resolveErr <- reader.ResolveWorkerClaimGuard(ctx, guard)
	}()
	close(begin)
	grant, resolve := <-grantErr, <-resolveErr
	if resolve != nil {
		t.Fatal(resolve)
	}
	decision, found, err := reader.ReadFixedWorkerClaim(ctx, guard)
	if err != nil || !found {
		t.Fatalf("concurrent decision disappeared: %t, %v", found, err)
	}
	if decision.State == FixedWorkerClaimGranted && (grant != nil || !decision.Live || decision.Generation != 1) ||
		decision.State == FixedWorkerClaimAborted && (!errors.Is(grant, ErrFixedWorkerClaimConflict) || decision.Live || decision.Generation != 0) ||
		decision.State != FixedWorkerClaimGranted && decision.State != FixedWorkerClaimAborted {
		t.Fatalf("both contenders won or no immutable decision survived: %+v, grant=%v", decision, grant)
	}
}

func TestScyllaExecutionFixedWorkerClaimRecoversExpiryAndFencesOldEpoch(t *testing.T) {
	ctx, writer, reader, queue := openFixedAdmissionRunPair(t)
	held := prepareWorkerClaimAdmission(t, ctx, writer, queue, "worker-claim-expiry", "run-worker-expiry")
	if _, err := writer.ConfirmFixedRunHeld(ctx, held); err != nil {
		t.Fatal(err)
	}
	old := WorkerClaimGuard{RunID: held.RunID, OperationID: newFixedRunTestOp(t), Epoch: 1}
	prepared, err := writer.PrepareFixedWorkerClaim(ctx, held, "expired-worker", old, 30*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	stop := time.NewTimer(2 * time.Second)
	defer stop.Stop()
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	for {
		expired, err := reader.RecoverExpiredWorkerClaim(ctx, old)
		if err != nil {
			t.Fatal(err)
		}
		if expired {
			break
		}
		select {
		case <-poll.C:
		case <-stop.C:
			t.Fatalf("database did not recover preparation expiring at %v", prepared.Deadline)
		}
	}
	if decision, found, err := writer.ReadFixedWorkerClaim(ctx, old); err != nil || !found || decision.State != FixedWorkerClaimAborted {
		t.Fatalf("expired decision was not durably aborted: %+v, %t, %v", decision, found, err)
	}
	next := WorkerClaimGuard{RunID: held.RunID, OperationID: newFixedRunTestOp(t), Epoch: 2}
	if _, err := reader.PrepareFixedWorkerClaim(ctx, held, "replacement-worker", next, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := writer.ResolveWorkerClaimGuard(ctx, old); err != nil {
		t.Fatalf("previously aborted guard could not clear during the next epoch: %v", err)
	}
	if _, err := writer.grantFixedWorkerClaim(ctx, old, time.Minute, time.Time{}); !errors.Is(err, ErrFixedWorkerClaimConflict) {
		t.Fatalf("expired Worker epoch regained authority: %v", err)
	}
	if cancelled, err := writer.CancelUnstartedFixedRun(ctx, held, "cancel during prepare"); err != nil || cancelled.Status != "cancelled" {
		t.Fatalf("cancelling an unstarted reservation failed: %+v, %v", cancelled, err)
	}
	if decision, found, err := reader.ReadFixedWorkerClaim(ctx, next); err != nil || !found ||
		decision.State != FixedWorkerClaimAborted || decision.Live {
		t.Fatalf("run cancellation left its prepared claim active: %+v, %t, %v", decision, found, err)
	}
	if _, err := reader.grantFixedWorkerClaim(ctx, next, time.Minute, time.Time{}); !errors.Is(err, ErrFixedWorkerClaimConflict) {
		t.Fatalf("cancelled run acquired its first Worker lease: %v", err)
	}
}
