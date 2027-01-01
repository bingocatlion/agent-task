// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

type fixedAdmissionReadObserver struct {
	table           string
	batched         atomic.Int32
	single          atomic.Int32
	fifoReads       atomic.Int32
	transitionReads atomic.Int32
	receiptReads    atomic.Int32
}

func (o *fixedAdmissionReadObserver) ObserveQuery(_ context.Context, query gocql.ObservedQuery) {
	switch {
	case strings.HasPrefix(query.Statement, "SELECT kind,run_id,version,next_seq,occupied,receipt,ticket_version,current_ticket,page_first_seq FROM "+o.table):
		o.transitionReads.Add(1)
	case strings.HasPrefix(query.Statement, "SELECT receipt,version FROM "+o.table):
		o.receiptReads.Add(1)
	case strings.HasPrefix(query.Statement, "SELECT kind,run_id,version,receipt,ticket_version,current_ticket,page_first_seq FROM "+o.table):
		o.batched.Add(1)
	case strings.HasPrefix(query.Statement, "SELECT kind,version,receipt,ticket_version,current_ticket,page_first_seq FROM "+o.table):
		o.single.Add(1)
	case strings.HasPrefix(query.Statement, "SELECT version,next_seq,occupied,receipt FROM "+o.table),
		strings.HasPrefix(query.Statement, "SELECT sequence,version,receipt FROM "+o.table),
		strings.HasPrefix(query.Statement, "SELECT version,receipt,ticket_version,current_ticket,page_first_seq FROM "+o.table):
		o.fifoReads.Add(1)
	}
}

func TestScyllaExecutionPackedFixedAdmissionRuntimeRF3(t *testing.T) {
	_, session, keyspace := testScyllaCatalogWithReplication(t, 3)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	base, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, base, base.TargetVersion, err)
	installTestWorkflowReferenceCatalog(t, ctx, session, keyspace)
	before, err := ApplyRunFamilyExecutionCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, before, before.TargetVersion, err)
	installed, err := ApplyPackedFixedAdmissionCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, installed, before.Version+1, err)
	queue, err := OpenFixedAdmissionQueue(ctx, session, keyspace)
	if err != nil || !queue.packedLayout {
		t.Fatalf("could not open the packed-capable queue: %v", err)
	}
	peerSession, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peerSession.Close)
	peer, err := OpenFixedAdmissionQueue(ctx, peerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	legacy := &FixedAdmissionQueue{session: peerSession, table: peer.table, heldIndex: true}

	entries := func(t *testing.T, prefix string) []fixedAdmissionEnqueueEntry {
		t.Helper()
		group := make([]fixedAdmissionEnqueueEntry, packedAdmissionWidth)
		for i := range group {
			id := fixedAdmissionTestRun(t, fmt.Sprintf("%s-%d", prefix, i))
			group[i] = fixedAdmissionEnqueueEntry{runID: id, op: packedAdmissionInitialOperation(id)}
		}
		return group
	}

	t.Run("eight-tickets-and-fixed-lifecycle-use-the-migrated-catalog", func(t *testing.T) {
		const runner = "packed-runtime-fixed"
		if err := ActivatePackedFixedAdmissionRunner(ctx, session, keyspace, runner); err != nil {
			t.Fatal(err)
		}
		group := entries(t, "packed-runtime-fixed")
		var confirmed fixedAdmissionHead
		results := queue.enqueueBatchWithConfirmedHead(ctx, runner, group, &confirmed)
		if !confirmed.packed || confirmed.queued != int64(len(group)) || confirmed.sequence != int64(len(group)) || confirmed.version != int64(len(group))+1 {
			t.Fatalf("packed append cannot confirm one eight-ticket head: %+v", confirmed)
		}
		for i, result := range results {
			if result.err != nil || result.ticket.Sequence != int64(i+1) || result.ticket.RunID != group[i].runID {
				t.Fatalf("packed batch member %d: %+v", i, result)
			}
			if ticket, found, err := peer.ReadTicket(ctx, runner, group[i].runID); !found || err != nil || ticket != result.ticket {
				t.Fatalf("peer did not read new ticket %d: found=%t, err=%v", i, found, err)
			}
		}
		first := results[0].ticket
		if got, found, err := peer.Head(ctx, runner); !found || err != nil || got != first {
			t.Fatalf("expected packed FIFO head: found=%t, err=%v", found, err)
		}
		if _, err := queue.Reserve(ctx, results[1].ticket, 1, fixedAdmissionTestOperation(t)); !errors.Is(err, ErrFixedAdmissionNotHead) {
			t.Fatalf("packed reservation bypassed an older head: %v", err)
		}
		held, err := queue.Reserve(ctx, first, 1, fixedAdmissionTestOperation(t))
		if err != nil || !verifyRunTicket(held, FixedAdmissionHeld) {
			t.Fatalf("could not reserve the published head: ticket=%+v, err=%v", held, err)
		}
		if slots, next, err := legacy.ListHeld(ctx, runner, 0, 2); err != nil || len(slots) != 0 || next != held.Sequence {
			t.Fatalf("legacy Worker received a packed fixed ticket: slots=%+v, next=%d, err=%v", slots, next, err)
		}
		if slots, next, err := peer.ListHeld(ctx, runner, 0, 2); err != nil || len(slots) != 1 || slots[0] != held || next != held.Sequence {
			t.Fatalf("version-aware Worker did not receive the held ticket: slots=%+v, next=%d, err=%v", slots, next, err)
		}
		release := fixedAdmissionTestOperation(t)
		final, err := peer.Release(ctx, held, release)
		if err != nil || !verifyRunTicket(final, FixedAdmissionReleased) {
			t.Fatalf("packed release did not settle the original ticket: ticket=%+v, err=%v", final, err)
		}
		if replay, err := queue.Release(ctx, held, release); err != nil || replay != final {
			t.Fatalf("packed release replay changed the exact receipt: %+v, err=%v", replay, err)
		}
		if replay, err := peer.Enqueue(ctx, runner, first.RunID, first.OperationID); err != nil || replay != first {
			t.Fatalf("packed initial receipt changed after releasing the slot: %+v, err=%v", replay, err)
		}
		if err := queue.AckPending(ctx, final); err != nil {
			t.Fatal(err)
		}
		if hold, err := peer.Load(ctx, runner); err != nil || hold.OccupiedRuns != 0 || hold.QueuedRuns != 7 {
			t.Fatalf("packed transition changed unrelated Runner counters: %+v, err=%v", hold, err)
		}
	})

	t.Run("held-pages-batch-current-lookups-and-skip-settled-hints", func(t *testing.T) {
		const runner = "packed-runtime-held-pages"
		legacyID := fixedAdmissionTestRun(t, runner+"-legacy")
		oldQueued, err := legacy.Enqueue(ctx, runner, legacyID, packedAdmissionInitialOperation(legacyID))
		if err != nil {
			t.Fatal(err)
		}
		oldHeld, err := legacy.Reserve(ctx, oldQueued, 0, fixedAdmissionTestOperation(t))
		if err != nil {
			t.Fatal(err)
		}
		oldReleased, err := legacy.Release(ctx, oldHeld, fixedAdmissionTestOperation(t))
		if err != nil {
			t.Fatal(err)
		}
		if err := legacy.AckPending(ctx, oldReleased); err != nil {
			t.Fatal(err)
		}
		if err := ActivatePackedFixedAdmissionRunner(ctx, session, keyspace, runner); err != nil {
			t.Fatal(err)
		}
		first := entries(t, runner+"-first")
		second := entries(t, runner+"-second")[:4]
		queued := append(queue.enqueueBatch(ctx, runner, first), queue.enqueueBatch(ctx, runner, second)...)
		held := make([]FixedAdmissionTicket, 0, len(queued))
		for _, result := range queued {
			if result.err != nil {
				t.Fatal(result.err)
			}
			ticket, err := queue.Reserve(ctx, result.ticket, 0, fixedAdmissionTestOperation(t))
			if err != nil {
				t.Fatal(err)
			}
			held = append(held, ticket)
		}
		last := held[len(held)-1]
		if _, err := peer.Release(ctx, last, fixedAdmissionTestOperation(t)); err != nil {
			t.Fatal(err)
		}
		// A stale migration-style index hint can survive independently of the
		// authoritative ticket. Restore two such hints to exercise both layouts.
		for _, stale := range []FixedAdmissionTicket{oldHeld, last} {
			body, err := json.Marshal(stale)
			if err != nil {
				t.Fatal(err)
			}
			stmt := "INSERT INTO " + queue.table + " (runner_id,kind,sequence,run_id,version,receipt) VALUES (?,?,?,?,?,?) IF NOT EXISTS"
			applied, err := queue.query(ctx, stmt, runner, fixedAdmissionHeldKind, stale.Sequence, stale.RunID, stale.Version, body).
				Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).MapScanCAS(make(map[string]any))
			if err != nil || !applied {
				t.Fatalf("could not insert a stale held hint: applied=%t err=%v", applied, err)
			}
		}
		cluster, err := testScyllaConnection(t, keyspace).cluster()
		if err != nil {
			t.Fatal(err)
		}
		observer := &fixedAdmissionReadObserver{table: queue.table}
		cluster.QueryObserver = observer
		readerSession, err := cluster.CreateSession()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(readerSession.Close)
		reader, err := OpenFixedAdmissionQueue(ctx, readerSession, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		live, next, err := reader.ListHeld(ctx, runner, 0, 32)
		if err != nil || !slices.Equal(live, held[:len(held)-1]) || next != last.Sequence {
			t.Fatalf("held page lost live FIFO order or skipped its stale cursor: live=%d next=%d err=%v", len(live), next, err)
		}
		if observer.batched.Load() != 2 || observer.single.Load() != 0 {
			t.Fatalf("thirteen hints must use two bounded Runner-partition reads: batched=%d single=%d", observer.batched.Load(), observer.single.Load())
		}
		if tail, cursor, err := reader.ListHeld(ctx, runner, held[len(held)-2].Sequence, 1); err != nil || len(tail) != 0 || cursor != last.Sequence {
			t.Fatalf("single stale hint became a candidate or stalled the cursor: cursor=%d err=%v", cursor, err)
		}
	})

	t.Run("packed-fifo-head-reuse-requires-the-current-serial-version", func(t *testing.T) {
		const runner = "packed-runtime-head-reuse"
		if err := ActivatePackedFixedAdmissionRunner(ctx, session, keyspace, runner); err != nil {
			t.Fatal(err)
		}
		offers := queue.enqueueBatch(ctx, runner, entries(t, runner))
		for _, offer := range offers {
			if offer.err != nil {
				t.Fatal(offer.err)
			}
		}
		cluster, err := testScyllaConnection(t, keyspace).cluster()
		if err != nil {
			t.Fatal(err)
		}
		observer := &fixedAdmissionReadObserver{table: queue.table}
		cluster.QueryObserver = observer
		readerSession, err := cluster.CreateSession()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(readerSession.Close)
		reader, err := OpenFixedAdmissionQueue(ctx, readerSession, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		assertHead := func(want FixedAdmissionTicket, queries int32) {
			t.Helper()
			before := observer.fifoReads.Load()
			ticket, found, err := reader.Head(ctx, runner)
			if err != nil || !found || ticket != want {
				t.Fatalf("expected the current FIFO head: found=%t err=%v", found, err)
			}
			if observed := observer.fifoReads.Load() - before; observed != queries {
				t.Fatalf("FIFO head read made %d serial queries, want %d", observed, queries)
			}
		}
		assertHead(offers[0].ticket, 3)
		assertHead(offers[0].ticket, 1)
		if _, err := peer.Reserve(ctx, offers[0].ticket, 1, fixedAdmissionTestOperation(t)); err != nil {
			t.Fatal(err)
		}
		assertHead(offers[1].ticket, 3)
		assertHead(offers[1].ticket, 1)
		if _, err := peer.Reject(ctx, offers[1].ticket, fixedAdmissionTestOperation(t)); err != nil {
			t.Fatal(err)
		}
		assertHead(offers[2].ticket, 3)
		assertHead(offers[2].ticket, 1)
	})

	t.Run("packed-transition-reads-replay-head-and-ticket-together", func(t *testing.T) {
		const runner = "packed-runtime-transition-snapshot"
		if err := ActivatePackedFixedAdmissionRunner(ctx, session, keyspace, runner); err != nil {
			t.Fatal(err)
		}
		offers := queue.enqueueBatch(ctx, runner, entries(t, runner)[:2])
		first, second := offers[0].ticket, offers[1].ticket
		for _, offer := range offers {
			if offer.err != nil {
				t.Fatal(offer.err)
			}
		}
		cluster, err := testScyllaConnection(t, keyspace).cluster()
		if err != nil {
			t.Fatal(err)
		}
		observer := &fixedAdmissionReadObserver{table: queue.table}
		cluster.QueryObserver = observer
		workerSession, err := cluster.CreateSession()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(workerSession.Close)
		worker, err := OpenFixedAdmissionQueue(ctx, workerSession, keyspace)
		if err != nil {
			t.Fatal(err)
		}

		reserveID := fixedAdmissionTestOperation(t)
		held, err := worker.Reserve(ctx, first, 1, reserveID)
		if err != nil || !verifyRunTicket(held, FixedAdmissionHeld) {
			t.Fatalf("reserve the first ticket: ticket=%+v err=%v", held, err)
		}
		if n := observer.transitionReads.Load(); n != 1 {
			t.Fatalf("reserve made %d transition snapshots, want 1", n)
		}
		if n := observer.fifoReads.Load(); n != 1 {
			t.Fatalf("reserve made %d standalone FIFO reads, want only the page read", n)
		}

		releaseID := fixedAdmissionTestOperation(t)
		final, err := peer.Release(ctx, held, releaseID)
		if err != nil || !verifyRunTicket(final, FixedAdmissionReleased) {
			t.Fatalf("independent session could not release the original hold: ticket=%+v err=%v", final, err)
		}
		if replay, err := worker.Reserve(ctx, first, 1, reserveID); err != nil || replay != held {
			t.Fatalf("reserve replay must return the original hold after release: ticket=%+v err=%v", replay, err)
		}
		if _, err := worker.Reserve(ctx, second, 1, reserveID); !errors.Is(err, ErrFixedAdmissionConflict) {
			t.Fatalf("operation replay admitted a different ticket: %v", err)
		}
		if _, err := worker.Release(ctx, held, first.OperationID); !errors.Is(err, ErrFixedAdmissionConflict) {
			t.Fatalf("release reused the immutable initial-operation key: %v", err)
		}
		if replay, err := worker.Release(ctx, held, releaseID); err != nil || replay != final {
			t.Fatalf("release replay must return the original receipt: ticket=%+v err=%v", replay, err)
		}
		if _, err := worker.Reject(ctx, second, fixedAdmissionTestOperation(t)); err != nil {
			t.Fatalf("reject the next queued ticket: %v", err)
		}
		if n := observer.transitionReads.Load(); n != 6 {
			t.Fatalf("six operations made %d transition snapshots, want 6", n)
		}
		if observer.receiptReads.Load() != 0 || observer.single.Load() != 0 || observer.fifoReads.Load() != 2 {
			t.Fatalf("transition issued separate receipt, ticket or head reads: receipt=%d ticket=%d fifo=%d",
				observer.receiptReads.Load(), observer.single.Load(), observer.fifoReads.Load())
		}
	})

	t.Run("packed-transition-retains-the-head-fence-across-pages", func(t *testing.T) {
		const runner = "packed-runtime-transition-fence"
		if err := ActivatePackedFixedAdmissionRunner(ctx, session, keyspace, runner); err != nil {
			t.Fatal(err)
		}
		firstPage := queue.enqueueBatch(ctx, runner, entries(t, runner+"-first"))
		if firstPage[0].err != nil {
			t.Fatal(firstPage[0].err)
		}
		first := firstPage[0].ticket
		head, err := queue.readHead(ctx, runner)
		if err != nil {
			t.Fatal(err)
		}
		row, found, err := queue.readCurrentAdmissionTicket(ctx, runner, first.RunID)
		if err != nil || !found || row.ticket != first || row.pageFirst != first.Sequence {
			t.Fatalf("first ticket did not resolve to the original page: %+v, found=%t, err=%v", row, found, err)
		}

		// An independent writer advances the head while the first ticket
		// and its FIFO page still match the snapshot.
		secondPage := peer.enqueueBatch(ctx, runner, entries(t, runner+"-second"))
		if secondPage[0].err != nil {
			t.Fatal(secondPage[0].err)
		}
		if _, err := queue.Reserve(ctx, secondPage[0].ticket, 1, fixedAdmissionTestOperation(t)); !errors.Is(err, ErrFixedAdmissionNotHead) {
			t.Fatalf("the first ticket on a later page bypassed FIFO: %v", err)
		}
		op := fixedAdmissionTestOperation(t)
		batch, _, err := queue.planPackedAdmissionTransition(ctx, head, row.ticket, row.pageFirst, FixedAdmissionHeld, op, 1)
		if err != nil {
			t.Fatal(err)
		}
		if applied, err := queue.executeAdmissionBatchCAS(batch); err != nil || applied {
			t.Fatalf("the original head allowed a stale reservation: applied=%t err=%v", applied, err)
		}
		if _, found, err := peer.readOperation(ctx, runner, op); err != nil || found {
			t.Fatalf("the rejected reservation published an operation receipt: found=%t err=%v", found, err)
		}
		if live, found, err := peer.Head(ctx, runner); err != nil || !found || live != first {
			t.Fatalf("the rejected reservation changed the head: ticket=%+v found=%t err=%v", live, found, err)
		}
		held, err := queue.Reserve(ctx, first, 1, op)
		if err != nil || !verifyRunTicket(held, FixedAdmissionHeld) {
			t.Fatalf("reserving the original ticket with a fresh head failed: ticket=%+v err=%v", held, err)
		}
	})

	t.Run("legacy-and-packed-auto-share-the-catalog-without-sharing-ticket-keys", func(t *testing.T) {
		const oldRunner = "packed-runtime-legacy"
		old := entries(t, "packed-runtime-legacy")
		var confirmed fixedAdmissionHead
		results := queue.enqueueBatchWithConfirmedHead(ctx, oldRunner, old, &confirmed)
		if confirmed.packed || confirmed.sequence != int64(len(old)) || confirmed.queued != int64(len(old)) {
			t.Fatalf("capable API changed the legacy Runner format: %+v", confirmed)
		}
		for i, result := range results {
			if result.err != nil || result.ticket.RunID != old[i].runID || result.ticket.Sequence != int64(i+1) {
				t.Fatalf("legacy split lost a ticket or FIFO order: %d %+v", i, result)
			}
		}
		if err := ActivatePackedFixedAdmissionRunner(ctx, session, keyspace, oldRunner); !errors.Is(err, ErrFixedAdmissionConflict) {
			t.Fatalf("activation accepted a nonempty legacy Runner queue: %v", err)
		}

		const runner = "packed-runtime-auto"
		if err := ActivatePackedFixedAdmissionRunner(ctx, session, keyspace, runner); err != nil {
			t.Fatal(err)
		}
		coordinator := &FixedAdmissionCoordinator{queue: queue}
		auto := withProjectAutoRunner(domain.Run{ID: fixedAdmissionTestRun(t, "packed-runtime-auto")}, runner)
		initial, held, err := coordinator.reserveProjectAuto(ctx, auto, 1, 1)
		if err != nil || !verifyRunTicket(initial, FixedAdmissionQueued) || !relatedRunTicket(initial, held, 1) {
			t.Fatalf("packed Auto did not reserve a real slot: %v", err)
		}
		if got, found, err := peer.ReadTicket(ctx, runner, auto.ID); err != nil || !found || got != held {
			t.Fatalf("packed Auto cannot resolve current slot: found=%t, err=%v", found, err)
		}
		if _, found, err := legacy.ReadTicket(ctx, runner, auto.ID); err != nil || found {
			t.Fatalf("legacy Worker can resolve a packed Auto slot: found=%t, err=%v", found, err)
		}
		if _, err := queue.Enqueue(ctx, runner, auto.ID, packedAdmissionInitialOperation(auto.ID)); !errors.Is(err, ErrFixedAdmissionConflict) {
			t.Fatalf("fixed enqueue accepted an existing packed Auto run: %v", err)
		}
		fixed := fixedAdmissionTestRun(t, "ahead-of-next-automatic-placement")
		queued, err := peer.Enqueue(ctx, runner, fixed, packedAdmissionInitialOperation(fixed))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := peer.Reserve(ctx, queued, 1, fixedAdmissionTestOperation(t)); !errors.Is(err, ErrFixedAdmissionAtCapacity) {
			t.Fatalf("fixed promotion ignored an Auto-held slot: %v", err)
		}
		finished, err := queue.Release(ctx, held, admissionOperation(auto.ID, 1, "release"))
		if err != nil || !verifyRunTicket(finished, FixedAdmissionReleased) {
			t.Fatalf("normal Auto completion could not release packed slot: %v", err)
		}
		if got, found, err := peer.ReadTicket(ctx, runner, auto.ID); !found || err != nil || got != finished {
			t.Fatalf("normal Auto release could not be read back: found=%t, err=%v", found, err)
		}
		if err := peer.AckPending(ctx, finished); err != nil {
			t.Fatal(err)
		}
		if got, err := peer.Reserve(ctx, queued, 1, fixedAdmissionTestOperation(t)); err != nil || !verifyRunTicket(got, FixedAdmissionHeld) {
			t.Fatalf("fixed Runner slot was not reusable after the Auto release: %v", err)
		}
	})
	if !t.Failed() {
		t.Log("scylla-packed-runtime migrated_catalog=true eight_entry_batch=true fixed_fifo_and_release=true legacy_batch_preserved=true auto_current_row_isolated=true shared_runner_capacity=true")
	}
}
