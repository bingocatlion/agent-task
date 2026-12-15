// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionFixedRunAdmissionOwnsExactReceipt(t *testing.T) {
	ctx, writer, reader, queue := openFixedAdmissionRunPair(t)
	dispatch, initial := prepareFixedTestRun(t, ctx, writer, "fixed-exact", "fixed-runner")
	stored, found, err := reader.ReadFixedRunAdmission(ctx, initial.ID)
	if err != nil || !found || stored.State != FixedRunAwaitingTicket ||
		stored.Run.Status != "queued" || stored.Run.AdmissionState != FixedAdmissionQueued || stored.Ticket != (FixedAdmissionTicket{}) {
		t.Fatalf("run partition did not persist the awaiting-ticket marker: %t, %v", found, err)
	}
	if replay, created, err := reader.CreateFixedAdmissionRun(ctx, initialFixedProposal(dispatch.ProjectID, "fixed-runner"), dispatch); err != nil ||
		created || replay.ID != initial.ID || replay.Revision != initial.Revision {
		t.Fatalf("prepared dispatch replay changed the original run: %t, %v", created, err)
	}
	dispatch.Fingerprint = "changed-input"
	if _, _, err := writer.CreateFixedAdmissionRun(ctx, initialFixedProposal(dispatch.ProjectID, "fixed-runner"), dispatch); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("fingerprint mismatch was not refused: %v", err)
	}
	if _, err := writer.CancelQueuedRun(initial.ID); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("generic cancellation changed the awaiting-ticket graph: %v", err)
	}
	if _, err := writer.RequestRunCancel(initial.ID); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("generic control changed the awaiting-ticket graph: %v", err)
	}
	if err := writer.PutRunAtRevision(initial, initial.Revision); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("generic graph write changed the awaiting-ticket graph: %v", err)
	}

	other := enqueueFixedRunTest(t, ctx, queue, "wrong-runner", initial.ID)
	if _, err := writer.AttachFixedRunTicket(ctx, other); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("an authentic offer from the wrong Runner reached the run: %v", err)
	}
	ticket := enqueueFixedRunTest(t, ctx, queue, "fixed-runner", initial.ID)
	attached, err := reader.AttachFixedRunTicket(ctx, ticket)
	if err != nil || attached.Revision != initial.Revision+1 || attached.Status != "queued" {
		t.Fatalf("exact queue receipt did not attach once: %v", err)
	}
	duplicate, err := writer.AttachFixedRunTicket(ctx, ticket)
	if err != nil || duplicate.Revision != attached.Revision {
		t.Fatalf("attach replay mutated the run: %v", err)
	}
	held := reserveFixedRunTest(t, ctx, queue, ticket)
	wrong := held
	wrong.Sequence++
	if _, err := writer.ConfirmFixedRunHeld(ctx, wrong); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("held receipt from the wrong sequence was accepted: %v", err)
	}

	type confirmation struct {
		run domain.Run
		err error
	}
	barrier, results := make(chan struct{}), make(chan confirmation, 2)
	for _, store := range []*RunsRepo{writer, reader} {
		go func() {
			<-barrier
			run, err := store.ConfirmFixedRunHeld(ctx, held)
			results <- confirmation{run: run, err: err}
		}()
	}
	close(barrier)
	for range 2 {
		result := <-results
		if result.err != nil || result.run.Revision != attached.Revision+1 || result.run.Status != "running" ||
			result.run.AdmissionState != FixedAdmissionHeld {
			t.Fatalf("stable held replay did not return the single committed transition: %v", result.err)
		}
	}
	header, err := reader.RunHeader(initial.ID)
	if err != nil || header.Status != "running" || header.Revision != attached.Revision+1 || header.AdmissionState != FixedAdmissionHeld {
		t.Fatalf("held graph and header were not published together: %v", err)
	}
	if err := reader.TryAcquireRunLease(initial.ID, "unwired-worker", 0, time.Minute); !errors.Is(err, runstore.ErrRunCannotBeLeased) {
		t.Fatalf("v9 evidence enabled the legacy worker path: %v", err)
	}
	if proof, err := reader.FixedRunReleaseReadiness(ctx, held); err != nil || proof.Ready {
		t.Fatalf("active run was ready to release without cancellation: %v", err)
	}
	cancelled, err := writer.CancelUnstartedFixedRun(ctx, held, "owner requested cancellation")
	if err != nil || cancelled.Status != "cancelled" || cancelled.Revision != header.Revision+1 {
		t.Fatalf("exact held but unstarted run could not cancel: %v", err)
	}
	if err := writer.DeleteRun(initial.ID); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("deletion broke unreconciled admission: %v", err)
	}
	proof, err := reader.FixedRunReleaseReadiness(ctx, held)
	if err != nil || !proof.Ready || proof.RequiresCleanup || proof.Revision != cancelled.Revision || proof.Generation != 0 {
		t.Fatalf("unstarted terminal release proof is inconsistent: %+v, %v", proof, err)
	}
	released, err := queue.Release(ctx, held, newFixedRunTestOp(t))
	if err != nil {
		t.Fatal(err)
	}
	final, err := reader.SettleFixedRunAdmission(ctx, released, "")
	if err != nil || final.Status != "cancelled" || final.AdmissionState != FixedAdmissionReleased || final.Revision != cancelled.Revision+1 {
		t.Fatalf("the exact terminal receipt did not settle run admission: %v", err)
	}
	replay, err := writer.SettleFixedRunAdmission(ctx, released, "irrelevant retry explanation")
	if err != nil || replay.Revision != final.Revision || len(replay.Events) != len(final.Events) {
		t.Fatalf("terminal receipt replay added another transition: %v", err)
	}
	if _, err := writer.ConfirmFixedRunHeld(ctx, held); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("stale held receipt reopened a released run: %v", err)
	}
	current, found, err := writer.ReadFixedRunAdmission(ctx, initial.ID)
	if err != nil || !found || current.State != FixedAdmissionReleased || current.Ticket != released {
		t.Fatalf("released receipt was not durable across connections: %v", err)
	}
}

func TestScyllaExecutionFixedRunAdmissionNeverAdoptsLegacyOrReopensCancellation(t *testing.T) {
	ctx, writer, reader, queue := openFixedAdmissionRunPair(t)
	legacy := runstore.Dispatch{ProjectID: "run-fixture-project", DispatchKey: "legacy-without-v9-marker", Fingerprint: "legacy-original"}
	proposal := initialFixedProposal(legacy.ProjectID, "legacy-runner")
	old, created, err := writer.CreateDispatchedRunContext(ctx, proposal, legacy)
	if err != nil || !created {
		t.Fatalf("unmanaged run fixture failed: %t, %v", created, err)
	}
	if _, _, err := reader.CreateFixedAdmissionRun(ctx, proposal, legacy); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("v9 adopted an unmarked historical dispatch: %v", err)
	}
	legacyTicket := enqueueFixedRunTest(t, ctx, queue, "legacy-runner", old.ID)
	if _, err := reader.AttachFixedRunTicket(ctx, legacyTicket); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("queue receipt alone adopted an unmanaged run: %v", err)
	}
	oldReplay, err := writer.RunForDispatch(legacy.ProjectID, legacy.DispatchKey, legacy.Fingerprint)
	if err != nil || oldReplay.ID != old.ID || oldReplay.Revision != old.Revision || oldReplay.Status != old.Status {
		t.Fatalf("unmanaged command's graph and dispatch receipt changed: %v", err)
	}
	if _, found, err := reader.ReadFixedRunAdmission(ctx, old.ID); err != nil || found {
		t.Fatalf("unmanaged run became schedulable to a coordinator: %t, %v", found, err)
	}

	_, run := prepareFixedTestRun(t, ctx, writer, "cancelled-before-confirmation", "race-runner")
	queued := enqueueFixedRunTest(t, ctx, queue, "race-runner", run.ID)
	if _, err := writer.AttachFixedRunTicket(ctx, queued); err != nil {
		t.Fatal(err)
	}
	cancelled, err := reader.CancelUnstartedFixedRun(ctx, queued, "")
	if err != nil || cancelled.Status != "cancelled" {
		t.Fatalf("queued cancellation failed: %v", err)
	}
	held := reserveFixedRunTest(t, ctx, queue, queued)
	if _, err := reader.ConfirmFixedRunHeld(ctx, held); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("late reservation reopened the cancelled graph: %v", err)
	}
	again, err := writer.CancelUnstartedFixedRun(ctx, held, "replayed with held successor")
	if err != nil || again.Revision != cancelled.Revision || again.Status != "cancelled" {
		t.Fatalf("cancellation replay with the held successor diverged: %v", err)
	}
	ready, err := reader.FixedRunReleaseReadiness(ctx, held)
	if err != nil || !ready.Ready || ready.RequiresCleanup {
		t.Fatalf("late held reservation was not safe to reconcile: %+v, %v", ready, err)
	}
	released, err := queue.Release(ctx, held, newFixedRunTestOp(t))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := writer.SettleFixedRunAdmission(ctx, released, ""); err != nil || got.Status != "cancelled" {
		t.Fatalf("exact late release did not preserve cancellation: %v", err)
	}

	_, denied := prepareFixedTestRun(t, ctx, writer, "rejected-before-hold", "race-runner")
	deniedTicket := enqueueFixedRunTest(t, ctx, queue, "race-runner", denied.ID)
	if _, err := writer.AttachFixedRunTicket(ctx, deniedTicket); err != nil {
		t.Fatal(err)
	}
	rejected, err := queue.Reject(ctx, deniedTicket, newFixedRunTestOp(t))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := reader.SettleFixedRunAdmission(ctx, rejected, "project grant changed"); err != nil ||
		got.Status != "failed" || got.AdmissionState != "unstarted" {
		t.Fatalf("Runner rejection did not terminate the original unstarted run: %v", err)
	}
}

func TestScyllaExecutionFixedRunAdmissionRequiresDrainedStartedRun(t *testing.T) {
	ctx, writer, reader, queue := openFixedAdmissionRunPair(t)
	_, initial := prepareFixedTestRun(t, ctx, writer, "needs-real-cleanup-proof", "cleanup-runner")
	queued := enqueueFixedRunTest(t, ctx, queue, "cleanup-runner", initial.ID)
	if _, err := writer.AttachFixedRunTicket(ctx, queued); err != nil {
		t.Fatal(err)
	}
	held := reserveFixedRunTest(t, ctx, queue, queued)
	if _, err := writer.ConfirmFixedRunHeld(ctx, held); err != nil {
		t.Fatal(err)
	}
	// Seed execution evidence through the native command LWT while the
	// production worker entry point remains gated. The test does not invent
	// a remote cleanup receipt or release a previously started run's slot.
	if _, err := writer.mutateRun(initial.ID, true, func(command runCommand) (runMutation, error) {
		run := command.run
		run.OwnerInstanceID, run.Generation, run.LeaseUntil = "fixture-worker", 1, command.serverNow.Add(time.Minute)
		return runMutation{run: run}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.mutateRun(initial.ID, false, func(command runCommand) (runMutation, error) {
		run := command.run
		run.Status = "succeeded"
		run.Nodes["gate"].Status, run.Nodes["gate"].Attempt = "running", 1
		run.Revision++
		return runMutation{run: run}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if proof, err := reader.FixedRunReleaseReadiness(ctx, held); err != nil || proof.Ready || !proof.RequiresCleanup {
		t.Fatalf("active lease and node did not hold slot: %+v, %v", proof, err)
	}
	if _, err := reader.CancelUnstartedFixedRun(ctx, held, "unsafe"); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("unstarted cancellation accepted a previously started run: %v", err)
	}
	// The release API rejects managed runs. Clear the lease injected by this
	// fixture through its own exact command fence so the active node is tested
	// independently of the Worker lease.
	if _, err := writer.mutateRun(initial.ID, true, func(command runCommand) (runMutation, error) {
		run := command.run
		if !runLease(run).HeldBy("fixture-worker", 1, command.serverNow) {
			return runMutation{}, runstore.ErrRunLeaseLost
		}
		run.OwnerInstanceID, run.LeaseUntil = "", time.Time{}
		return runMutation{run: run, condition: liveLease}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if proof, err := reader.FixedRunReleaseReadiness(ctx, held); err != nil || proof.Ready || !proof.RequiresCleanup {
		t.Fatalf("outstanding node stopped protecting slot once lease was released: %+v, %v", proof, err)
	}
	if _, err := writer.mutateRun(initial.ID, false, func(command runCommand) (runMutation, error) {
		run := command.run
		run.Nodes["gate"].Status = "succeeded"
		run.Revision++
		return runMutation{run: run}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if proof, err := reader.FixedRunReleaseReadiness(ctx, held); err != nil || !proof.Ready || !proof.RequiresCleanup || proof.Generation != 1 {
		t.Fatalf("drained started run did not require external cleanup proof: %+v, %v", proof, err)
	}
	if load, err := queue.Load(ctx, "cleanup-runner"); err != nil || load.OccupiedRuns != 1 {
		t.Fatalf("readiness inspection released a retained Runner slot: %+v, %v", load, err)
	}
}

func openFixedAdmissionRunPair(t *testing.T) (context.Context, *RunsRepo, *RunsRepo, *FixedAdmissionQueue) {
	t.Helper()
	ctx, first, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, first, keyspace, true); err != nil {
		t.Fatal(err)
	}
	second, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	writer, err := OpenRunsRepo(ctx, first, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := OpenRunsRepo(ctx, second, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := OpenFixedAdmissionQueue(ctx, second, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, writer, reader, queue
}

func initialFixedProposal(project, runner string) domain.Run {
	proposal := scyllaRunFixture(project)
	proposal.ExecutionContext.ExecutionRunnerID = runner
	return proposal
}

func prepareFixedTestRun(t *testing.T, ctx context.Context, store *RunsRepo, key, runner string) (runstore.Dispatch, domain.Run) {
	t.Helper()
	entry := runstore.Dispatch{ProjectID: "run-fixture-project", DispatchKey: key, Fingerprint: "fixed-admission-fixture"}
	proposed := initialFixedProposal(entry.ProjectID, runner)
	id, err := store.AllocateDispatchRunID(entry)
	if err != nil {
		t.Fatal(err)
	}
	proposed.ID, proposed.ExecutionContext.RunID, proposed.ExecutionContext.TraceID = id, id, id
	proposed.Events[0].RunID = id
	created, fresh, err := store.CreateFixedAdmissionRun(ctx, proposed, entry)
	if err != nil || !fresh || created.ID != id || created.ExecutionContext.TraceID != id || created.Events[0].RunID != id {
		t.Fatalf("cannot create a marked run with canonical pre-graph identity: %t, %v", fresh, err)
	}
	return entry, created
}

func enqueueFixedRunTest(t *testing.T, ctx context.Context, queue *FixedAdmissionQueue, runnerID, runID string) FixedAdmissionTicket {
	t.Helper()
	ticket, err := queue.Enqueue(ctx, runnerID, runID, newFixedRunTestOp(t))
	if err != nil {
		t.Fatal(err)
	}
	return ticket
}

func reserveFixedRunTest(t *testing.T, ctx context.Context, queue *FixedAdmissionQueue, queued FixedAdmissionTicket) FixedAdmissionTicket {
	t.Helper()
	ticket, err := queue.Reserve(ctx, queued, 1, newFixedRunTestOp(t))
	if err != nil {
		t.Fatal(err)
	}
	return ticket
}

func newFixedRunTestOp(t *testing.T) gocql.UUID {
	t.Helper()
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	return op
}

// An expired lease can leave a running graph with only pending nodes. Its
// durable generation still belongs to Worker recovery, even without an owner.
func TestScyllaExecutionCancelUnstartedAfterLeaseExpiry(t *testing.T) {
	ctx, writer, reader, queue := openFixedAdmissionRunPair(t)
	dispatch, initial := prepareFixedTestRun(t, ctx, writer, "expired-cancel", "expired-runner")
	queued := enqueueFixedRunTest(t, ctx, queue, "expired-runner", initial.ID)
	if _, err := writer.AttachFixedRunTicket(ctx, queued); err != nil {
		t.Fatal(err)
	}
	held := reserveFixedRunTest(t, ctx, queue, queued)
	if _, err := writer.ConfirmFixedRunHeld(ctx, held); err != nil {
		t.Fatal(err)
	}
	coordinator := &FixedAdmissionCoordinator{runs: reader, queue: queue}
	if allowed, err := coordinator.CanCancelUnstarted(ctx, initial.ID); err != nil || !allowed {
		t.Fatalf("held before first claim: allowed=%t err=%v", allowed, err)
	}
	if _, err := writer.mutateRun(initial.ID, true, func(command runCommand) (runMutation, error) {
		run := command.run
		run.Generation = 1
		return runMutation{run: run}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if allowed, err := coordinator.CanCancelUnstarted(ctx, initial.ID); err != nil || allowed {
		t.Fatalf("expired first lease: allowed=%t err=%v", allowed, err)
	}
	if err := coordinator.CancelUnstartedForProject(ctx, initial.ID, dispatch.ProjectID); !errors.Is(err, ErrFixedRunAdmissionConflict) {
		t.Fatalf("cancellation crossed expired first lease: %v", err)
	}
	if ticket, found, err := queue.ReadTicket(ctx, held.RunnerID, initial.ID); err != nil || !found || ticket != held {
		t.Fatalf("late cancellation changed the Runner reservation: %v", err)
	}
}
