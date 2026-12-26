// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gocql/gocql"
)

func testScyllaFixedAdmissionQueue(t *testing.T) (context.Context, *FixedAdmissionQueue, *FixedAdmissionQueue) {
	t.Helper()
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	open := func(native *gocql.Session) *FixedAdmissionQueue {
		t.Helper()
		queue, err := OpenFixedAdmissionQueue(ctx, native, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		return queue
	}
	return ctx, open(session), open(peer)
}

func fixedAdmissionTestOperation(t *testing.T) gocql.UUID {
	t.Helper()
	value, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func fixedAdmissionTestRun(t *testing.T, key string) string {
	t.Helper()
	id, err := RunIDForDispatch("fixed-admission-project", key)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustQueueFixedAdmission(t *testing.T, ctx context.Context, queue *FixedAdmissionQueue, target, key string) FixedAdmissionTicket {
	t.Helper()
	ticket, err := queue.Enqueue(ctx, target, fixedAdmissionTestRun(t, key), fixedAdmissionTestOperation(t))
	if err != nil {
		t.Fatal(err)
	}
	return ticket
}

func assertFixedAdmissionLoad(t *testing.T, ctx context.Context, queue *FixedAdmissionQueue, runnerID string, queued, held int) {
	t.Helper()
	load, err := queue.Load(ctx, runnerID)
	if err != nil || load.QueuedRuns != queued || load.OccupiedRuns != held || load.RunningRuns != 0 {
		t.Fatalf("unexpected FIFO counters: queued=%d held=%d running=%d err=%v", load.QueuedRuns, load.OccupiedRuns, load.RunningRuns, err)
	}
}

func TestScyllaExecutionFixedAdmissionWorkerIndexRecoversHistoricalTickets(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	db, plan := installScyllaCatalogBeforeProjectExtensions(t, ctx, session, keyspace)
	for _, step := range plan[4:catalogFixedAdmissionVersion] {
		receipt, err := db.prepare(ctx, step)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
			t.Fatal(err)
		}
		if err := db.seal(ctx, receipt); err != nil {
			t.Fatal(err)
		}
	}
	before, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || before.Version != catalogFixedAdmissionVersion || len(before.Attempts) != 0 {
		t.Fatalf("expected a sealed pre-Worker catalog: version=%d err=%v", before.Version, err)
	}

	const runner = "historical-fixed-worker"
	legacy := &FixedAdmissionQueue{session: session, table: qualifiedTable(keyspace, fixedAdmissionQueueTable)}
	legacyRuns := versionedRunsRepo(session, keyspace, before.Version)
	first := prepareWorkerClaimAdmission(t, ctx, legacyRuns, legacy, "index-held-first", runner)
	originalRun, err := legacyRuns.ConfirmFixedRunHeld(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	hold := func(key string) FixedAdmissionTicket {
		t.Helper()
		queued := mustQueueFixedAdmission(t, ctx, legacy, runner, key)
		held, err := legacy.Reserve(ctx, queued, 0, fixedAdmissionTestOperation(t))
		if err != nil {
			t.Fatal(err)
		}
		return held
	}
	second := hold("index-held-second")
	released, err := legacy.Release(ctx, hold("index-released"), fixedAdmissionTestOperation(t))
	if err != nil {
		t.Fatal(err)
	}
	queued := mustQueueFixedAdmission(t, ctx, legacy, runner, "index-queued")
	assertFixedAdmissionLoad(t, ctx, legacy, runner, 1, 2)
	for _, ticket := range []FixedAdmissionTicket{first, second, released, queued} {
		if _, _, found, err := legacy.readReceiptRow(ctx, runner, fixedAdmissionHeldKind, ticket.Sequence, ticket.RunID); err != nil || found {
			t.Fatalf("pre-Worker catalog already had a candidate for %q: found=%t err=%v", ticket.RunID, found, err)
		}
	}

	// Leave one correct index row from an interrupted attempt and a conflicting
	// row at the next coordinate. Recovery must keep the queue's authority.
	stage := func(ticket FixedAdmissionTicket) {
		t.Helper()
		body, err := json.Marshal(ticket)
		if err != nil {
			t.Fatal(err)
		}
		stmt := "INSERT INTO " + legacy.table + " (runner_id,kind,sequence,run_id,version,receipt) VALUES (?,?,?,?,?,?)"
		if err := legacy.query(ctx, stmt, runner, fixedAdmissionHeldKind, ticket.Sequence, ticket.RunID, ticket.Version, body).DefaultTimestamp(false).Exec(); err != nil {
			t.Fatal(err)
		}
	}
	stage(first)
	conflicting := second
	conflicting.OperationID = fixedAdmissionTestOperation(t)
	stage(conflicting)
	failed, err := ApplyCatalog(ctx, session, keyspace, false)
	if err == nil || !strings.Contains(err.Error(), "could not backfill held tickets") || failed.Version != before.Version ||
		len(failed.Attempts) != 1 || failed.Attempts[0].Version != catalogWorkerClaimVersion {
		t.Fatalf("conflicting index row did not fence the migration: version=%d attempts=%+v err=%v", failed.Version, failed.Attempts, err)
	}
	prepared := failed.Attempts[0]
	if prepared.BatchID == "" || prepared.State != catalogPrepared {
		t.Fatalf("failed upgrade lost its prepared audit record: %+v", prepared)
	}
	assertFixedAdmissionLoad(t, ctx, legacy, runner, 1, 2)
	stmt := "DELETE FROM " + legacy.table + " WHERE runner_id=? AND kind=? AND sequence=? AND run_id=?"
	if err := legacy.query(ctx, stmt, runner, fixedAdmissionHeldKind, second.Sequence, second.RunID).DefaultTimestamp(false).Exec(); err != nil {
		t.Fatal(err)
	}

	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	after, err := ApplyCatalog(ctx, peer, keyspace, false)
	if err != nil || after.Version != after.TargetVersion || len(after.Attempts) != 0 ||
		len(after.History) <= before.Version || after.History[before.Version].BatchID != prepared.BatchID ||
		!slices.Equal(after.History[:before.Version], before.History) {
		t.Fatalf("upgrade did not resume its exact prepared release: version=%d attempts=%+v err=%v", after.Version, after.Attempts, err)
	}
	upgraded, err := OpenFixedAdmissionQueue(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	for _, ticket := range []FixedAdmissionTicket{first, second, released, queued} {
		if got, found, err := upgraded.ReadTicket(ctx, runner, ticket.RunID); err != nil || !found || got != ticket {
			t.Fatalf("migration changed ticket %q: found=%t err=%v", ticket.RunID, found, err)
		}
		if got, found, err := upgraded.ReadOperation(ctx, runner, ticket.OperationID); err != nil || !found || got != ticket {
			t.Fatalf("migration changed operation evidence for %q: found=%t err=%v", ticket.RunID, found, err)
		}
	}
	if tickets, next, err := upgraded.ListHeld(ctx, runner, 0, 1); err != nil || !slices.Equal(tickets, []FixedAdmissionTicket{first}) || next != first.Sequence {
		t.Fatalf("first page lost original held Run: tickets=%+v next=%d err=%v", tickets, next, err)
	}
	if tickets, next, err := upgraded.ListHeld(ctx, runner, first.Sequence, 8); err != nil || !slices.Equal(tickets, []FixedAdmissionTicket{second}) || next != second.Sequence {
		t.Fatalf("remaining page included settled or queued work: tickets=%+v next=%d err=%v", tickets, next, err)
	}
	assertFixedAdmissionLoad(t, ctx, upgraded, runner, 1, 2)
	if head, found, err := upgraded.Head(ctx, runner); err != nil || !found || head != queued {
		t.Fatalf("catalog upgrade changed the next queued Run: found=%t err=%v", found, err)
	}
	upgradedRuns, err := OpenRunsRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	header, err := upgradedRuns.RunHeader(first.RunID)
	if err != nil || header.ID != originalRun.ID || header.Status != originalRun.Status ||
		header.Revision != originalRun.Revision || header.Generation != originalRun.Generation || header.OwnerInstanceID != "" {
		t.Fatalf("migration changed the original Run before Worker takeover: id=%q err=%v", header.ID, err)
	}
	guard := WorkerClaimGuard{RunID: first.RunID, OperationID: fixedAdmissionTestOperation(t), Epoch: 1}
	const worker = "post-upgrade-worker"
	if _, err := upgradedRuns.PrepareFixedWorkerClaim(ctx, first, worker, guard, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	claim, err := upgradedRuns.grantFixedWorkerClaim(ctx, guard, time.Minute, time.Time{})
	if err != nil || !claim.Live || claim.WorkerID != worker || claim.Generation != originalRun.Generation+1 {
		t.Fatalf("original held Run did not grant its first Worker lease: %+v %v", claim, err)
	}
	header, err = upgradedRuns.RunHeader(first.RunID)
	if err != nil || header.ID != originalRun.ID || header.OwnerInstanceID != worker || header.Revision != originalRun.Revision ||
		header.Generation != claim.Generation || !header.LeaseUntil.Equal(claim.LeaseUntil) {
		t.Fatalf("Worker lease was not attached to the original Run: id=%q err=%v", header.ID, err)
	}
}

func TestScyllaExecutionFixedAdmissionFIFOSlotAndPendingProof(t *testing.T) {
	ctx, first, peer := testScyllaFixedAdmissionQueue(t)
	const target = "private-fixed-a"
	one := mustQueueFixedAdmission(t, ctx, first, target, "first")
	two := mustQueueFixedAdmission(t, ctx, peer, target, "second")
	three := mustQueueFixedAdmission(t, ctx, first, target, "third")
	if one.Sequence != 1 || two.Sequence != 2 || three.Sequence != 3 || one.Epoch != 1 {
		t.Fatal("sequential offers were not assigned a stable FIFO order")
	}
	assertFixedAdmissionLoad(t, ctx, peer, target, 3, 0)
	if again, err := peer.Enqueue(ctx, target, one.RunID, one.OperationID); err != nil || again != one {
		t.Fatalf("exact offer replay changed its proof: %v", err)
	}
	if _, err := peer.Enqueue(ctx, target, one.RunID, fixedAdmissionTestOperation(t)); !errors.Is(err, ErrFixedAdmissionConflict) {
		t.Fatalf("different operation was able to take over an existing offer: %v", err)
	}
	if _, err := first.Enqueue(ctx, target, fixedAdmissionTestRun(t, "wrong-run"), one.OperationID); !errors.Is(err, ErrFixedAdmissionConflict) {
		t.Fatalf("existing offer proof was reused for another run: %v", err)
	}
	if _, err := peer.Reserve(ctx, two, 1, fixedAdmissionTestOperation(t)); !errors.Is(err, ErrFixedAdmissionNotHead) {
		t.Fatalf("non-head run reserved before the first run: %v", err)
	}
	if pending, err := first.Pending(ctx, target, 8); err != nil || len(pending) != 0 {
		t.Fatalf("failed promotion or enqueue produced a release/claim pending row: %v", err)
	}

	// A client on another connection can cancel exactly its queued tail.
	rejected, err := peer.Reject(ctx, three, fixedAdmissionTestOperation(t))
	if err != nil || rejected.State != FixedAdmissionRejected || rejected.Sequence != three.Sequence {
		t.Fatalf("non-head cancellation changed the queue identity: %v", err)
	}
	head, found, err := first.Head(ctx, target)
	if err != nil || !found || head != one {
		t.Fatalf("rejecting a non-head run changed the FIFO head: %v", err)
	}
	assertFixedAdmissionLoad(t, ctx, peer, target, 2, 0)

	op := fixedAdmissionTestOperation(t)
	held, err := first.Reserve(ctx, one, 1, op)
	if err != nil || held.State != FixedAdmissionHeld || held.Version != one.Version+1 || held.Sequence != one.Sequence || held.Epoch != one.Epoch {
		t.Fatalf("incorrect held ticket: %v", err)
	}
	assertFixedAdmissionLoad(t, ctx, peer, target, 1, 1)
	if _, err := peer.Reserve(ctx, two, 1, fixedAdmissionTestOperation(t)); !errors.Is(err, ErrFixedAdmissionAtCapacity) {
		t.Fatalf("head took a slot above current capacity: %v", err)
	}
	// An independent worker can find the unpropagated decision without a run ID.
	pending, err := peer.Pending(ctx, target, 1)
	if err != nil || len(pending) != 1 || pending[0] != held {
		t.Fatalf("lost response left no ordered recovery work: %v", err)
	}
	forged := held
	forged.OperationID = fixedAdmissionTestOperation(t)
	if err := peer.AckPending(ctx, forged); !errors.Is(err, ErrFixedAdmissionConflict) {
		t.Fatalf("an unrelated operation acknowledged a pending grant: %v", err)
	}
	released, err := peer.Release(ctx, held, fixedAdmissionTestOperation(t))
	if err != nil || released.State != FixedAdmissionReleased || released.Sequence != one.Sequence ||
		released.Version != held.Version+1 || released.Epoch != one.Epoch {
		t.Fatalf("release did not preserve exact offer identity: %v", err)
	}
	if err := first.AckPending(ctx, held); err != nil {
		t.Fatalf("superseded acknowledgement should reconcile harmlessly: %v", err)
	}
	pending, err = first.Pending(ctx, target, 8)
	if err != nil || !slices.Equal(pending, []FixedAdmissionTicket{released, rejected}) {
		t.Fatalf("older acknowledgement erased a newer pending transition: %v", err)
	}
	for _, ticket := range pending {
		if err := peer.AckPending(ctx, ticket); err != nil {
			t.Fatal(err)
		}
		if err := first.AckPending(ctx, ticket); err != nil {
			t.Fatalf("acknowledgement retry was not idempotent: %v", err)
		}
	}
	assertFixedAdmissionLoad(t, ctx, first, target, 1, 0)
	if again, err := peer.Release(ctx, held, released.OperationID); err != nil || again != released {
		t.Fatalf("exact release replay differed from immutable proof: %v", err)
	}
	if _, err := first.Release(ctx, held, fixedAdmissionTestOperation(t)); !errors.Is(err, ErrFixedAdmissionConflict) {
		t.Fatalf("stale held ticket could be released twice: %v", err)
	}
	if again, err := peer.Reserve(ctx, one, 1, op); err != nil || again != held {
		t.Fatalf("late reserve replay could not prove the original result: %v", err)
	}
	if latest, found, err := peer.ReadTicket(ctx, target, one.RunID); err != nil || !found || latest != released {
		t.Fatalf("late reserve replay reset the current terminal ticket: %v", err)
	}
	if operation, found, err := first.ReadOperation(ctx, target, rejected.OperationID); err != nil || !found || operation != rejected {
		t.Fatalf("clearing propagation erased a rejection receipt: %v", err)
	}
	if pending, err := peer.Pending(ctx, target, 8); err != nil || len(pending) != 0 {
		t.Fatalf("confirmed operations retained duplicate pending rows: %v", err)
	}
	next, err := first.Reserve(ctx, two, 1, fixedAdmissionTestOperation(t))
	if err != nil || next.Sequence != two.Sequence || next.State != FixedAdmissionHeld {
		t.Fatalf("released slot did not permit the next original FIFO entry: %v", err)
	}
	assertFixedAdmissionLoad(t, ctx, peer, target, 0, 1)
}

func TestScyllaExecutionFixedAdmissionConcurrentOffersAndExactUnknownAck(t *testing.T) {
	ctx, first, peer := testScyllaFixedAdmissionQueue(t)
	const target, other = "private-concurrent-a", "private-concurrent-b"
	stores := [2]*FixedAdmissionQueue{first, peer}
	var runs [8]string
	var ops [8]gocql.UUID
	var tickets [8]FixedAdmissionTicket
	var offerErrors [8]error
	for i := range runs {
		runs[i] = fixedAdmissionTestRun(t, fmt.Sprintf("equal-time-offer-%d", i))
		ops[i] = fixedAdmissionTestOperation(t)
	}
	start := make(chan struct{})
	var group sync.WaitGroup
	for i := range runs {
		group.Go(func() {
			<-start
			tickets[i], offerErrors[i] = stores[i%len(stores)].Enqueue(ctx, target, runs[i], ops[i])
		})
	}
	close(start)
	group.Wait()
	for _, err := range offerErrors {
		if err != nil {
			t.Fatal(err)
		}
	}
	sequences := append([]FixedAdmissionTicket(nil), tickets[:]...)
	slices.SortFunc(sequences, func(a, b FixedAdmissionTicket) int {
		if a.Sequence < b.Sequence {
			return -1
		}
		if a.Sequence > b.Sequence {
			return 1
		}
		return 0
	})
	for i, ticket := range sequences {
		if ticket.Sequence != int64(i+1) || ticket.State != FixedAdmissionQueued || ticket.Version != 1 || ticket.Epoch != 1 {
			t.Fatal("concurrent producers did not acquire distinct ordered tickets")
		}
	}
	head, found, err := peer.Head(ctx, target)
	if err != nil || !found || head != sequences[0] {
		t.Fatalf("concurrent FIFO winners were not visible in partition order: %v", err)
	}
	assertFixedAdmissionLoad(t, ctx, peer, target, len(tickets), 0)
	winner := raceFixedAdmissionChanges(t, stores, func(queue *FixedAdmissionQueue, op gocql.UUID) (FixedAdmissionTicket, error) {
		return queue.Reserve(ctx, head, 1, op)
	})
	if winner.State != FixedAdmissionHeld || winner.RunID != head.RunID || winner.Sequence != head.Sequence {
		t.Fatal("promotion race did not preserve the original FIFO winner")
	}
	assertFixedAdmissionLoad(t, ctx, first, target, len(tickets)-1, 1)
	if following, found, err := peer.Head(ctx, target); err != nil || !found || following != sequences[1] {
		t.Fatalf("single reservation removed more than one FIFO entry: %v", err)
	}
	unrelated := mustQueueFixedAdmission(t, ctx, peer, other, "separate-private-runner")
	if _, err := first.Reserve(ctx, unrelated, 1, fixedAdmissionTestOperation(t)); err != nil {
		t.Fatalf("full Runner A consumed Runner B's private slot: %v", err)
	}
	assertFixedAdmissionLoad(t, ctx, peer, other, 0, 1)

	released := raceFixedAdmissionChanges(t, stores, func(queue *FixedAdmissionQueue, op gocql.UUID) (FixedAdmissionTicket, error) {
		return queue.Release(ctx, winner, op)
	})
	if released.State != FixedAdmissionReleased || released.Version != 3 {
		t.Fatal("competing release did not persist one terminal decision")
	}
	assertFixedAdmissionLoad(t, ctx, peer, target, len(tickets)-1, 0)
	failedCaller, cancel := context.WithCancel(ctx)
	cancel()
	heldProof := fixedAdmissionEvidence{Ticket: winner, PreviousOperationID: head.OperationID}
	if applied, err := peer.confirmAdmissionOperation(failedCaller, heldProof); err != nil || !applied {
		t.Fatalf("late lost acknowledgement could not recover a committed reservation: %v", err)
	}
	forged := heldProof
	forged.PreviousOperationID = fixedAdmissionTestOperation(t)
	if applied, err := peer.confirmAdmissionOperation(failedCaller, forged); !errors.Is(err, ErrFixedAdmissionConflict) || applied {
		t.Fatalf("same operation with different predecessor was accepted: %v", err)
	}
	unknown := heldProof
	unknown.Ticket.OperationID = fixedAdmissionTestOperation(t)
	if applied, err := first.confirmAdmissionOperation(failedCaller, unknown); !errors.Is(err, ErrFixedAdmissionCommitUnknown) || applied {
		t.Fatalf("unrecorded operation was misclassified as committed: %v", err)
	}
	if current, exists, err := peer.ReadTicket(ctx, target, head.RunID); err != nil || !exists || current != released {
		t.Fatalf("read-back tried to run the reservation a second time: %v", err)
	}
}

func raceFixedAdmissionChanges(t *testing.T, stores [2]*FixedAdmissionQueue,
	attempt func(*FixedAdmissionQueue, gocql.UUID) (FixedAdmissionTicket, error),
) FixedAdmissionTicket {
	t.Helper()
	ops := [2]gocql.UUID{fixedAdmissionTestOperation(t), fixedAdmissionTestOperation(t)}
	var tickets [2]FixedAdmissionTicket
	var errs [2]error
	start := make(chan struct{})
	var group sync.WaitGroup
	for i, queue := range stores {
		group.Go(func() {
			<-start
			tickets[i], errs[i] = attempt(queue, ops[i])
		})
	}
	close(start)
	group.Wait()
	var result FixedAdmissionTicket
	winners := 0
	for i, err := range errs {
		if err == nil {
			result = tickets[i]
			winners++
		} else if !errors.Is(err, ErrFixedAdmissionConflict) && !errors.Is(err, ErrFixedAdmissionNotHead) &&
			!errors.Is(err, ErrFixedAdmissionAtCapacity) {
			t.Fatalf("conditional operation returned unexpected conflict: %v", err)
		}
	}
	if winners != 1 {
		t.Fatalf("expected exactly one irreversible decision, got %d", winners)
	}
	return result
}
