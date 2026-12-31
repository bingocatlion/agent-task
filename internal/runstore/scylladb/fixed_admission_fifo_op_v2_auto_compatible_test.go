// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

func (q fifoOpV2Queue) projectAutoTicketKind() int {
	if q.fenced {
		return fifoOpV2AutoCurrentKind
	}
	return q.FixedAdmissionQueue.projectAutoTicketKind()
}

func (q fifoOpV2Queue) readProjectAutoTicket(ctx context.Context, runner, runID string) (FixedAdmissionTicket, int, bool, error) {
	if !q.fenced {
		return q.FixedAdmissionQueue.readProjectAutoTicket(ctx, runner, runID)
	}
	if ticket, found, err := q.readPackedAutoTicket(ctx, runner, runID); err != nil || found {
		return ticket, fifoOpV2AutoCurrentKind, found, err
	}
	// A retained legacy terminal ticket may seed a later placement epoch.
	// A packed fixed operation must never be mistaken for an Auto predecessor.
	ticket, page, err := q.readCurrent(ctx, runner, runID)
	if errors.Is(err, gocql.ErrNotFound) {
		return FixedAdmissionTicket{}, 0, false, nil
	}
	if err != nil {
		return FixedAdmissionTicket{}, 0, false, err
	}
	if page != 0 || ticket.State != FixedAdmissionReleased || ticket.OperationID != admissionOperation(runID, ticket.Epoch, "project-auto-unplace") {
		return FixedAdmissionTicket{}, 0, false, ErrFixedAdmissionConflict
	}
	return ticket, fixedAdmissionTicketKind, true, nil
}

func (q fifoOpV2Queue) readPackedAutoTicket(ctx context.Context, runner, runID string) (FixedAdmissionTicket, bool, error) {
	ticket, found, err := q.FixedAdmissionQueue.readAdmissionTicketAtKind(ctx, runner, runID, fifoOpV2AutoCurrentKind)
	if err != nil || !found {
		return ticket, found, err
	}
	_, fence, found, err := q.readReceiptRow(ctx, runner, fixedAdmissionAutoFenceKind, ticket.Epoch, runID)
	if err != nil {
		return FixedAdmissionTicket{}, false, err
	}
	if !found || fence != projectAutoRunnerReserved {
		return FixedAdmissionTicket{}, false, errFixedAdmissionCorrupt
	}
	_, held, err := q.readProjectAutoReservation(ctx, runner, runID, ticket.Epoch)
	if err != nil {
		return FixedAdmissionTicket{}, false, err
	}
	if ticket == held {
		return ticket, true, nil
	}
	if ticket.State != FixedAdmissionReleased || !relatedRunTicket(held, ticket, 1) ||
		ticket.OperationID != admissionOperation(runID, ticket.Epoch, "project-auto-unplace") {
		return FixedAdmissionTicket{}, false, errFixedAdmissionCorrupt
	}
	proof, found, err := q.readOperation(ctx, runner, ticket.OperationID)
	if err != nil {
		return FixedAdmissionTicket{}, false, err
	}
	if !found || proof != (fixedAdmissionEvidence{Ticket: ticket, PreviousOperationID: held.OperationID}) {
		return FixedAdmissionTicket{}, false, errFixedAdmissionCorrupt
	}
	return ticket, true, nil
}

func (q fifoOpV2Queue) ReadTicket(ctx context.Context, runner, runID string) (FixedAdmissionTicket, bool, error) {
	if !q.fenced {
		return q.FixedAdmissionQueue.ReadTicket(ctx, runner, runID)
	}
	if !validFixedAdmissionScope(runner, runID) {
		return FixedAdmissionTicket{}, false, errFixedAdmissionInvalid
	}
	ticket, _, err := q.readCurrent(ctx, runner, runID)
	if errors.Is(err, gocql.ErrNotFound) {
		return FixedAdmissionTicket{}, false, nil
	}
	return ticket, err == nil, err
}

func (q fifoOpV2Queue) Head(ctx context.Context, runner string) (FixedAdmissionTicket, bool, error) {
	if !q.fenced {
		return q.FixedAdmissionQueue.Head(ctx, runner)
	}
	if !validRunnerID(runner) {
		return FixedAdmissionTicket{}, false, errFixedAdmissionInvalid
	}
	for range fixedAdmissionCASAttempts {
		before, err := q.readHead(ctx, runner)
		if err != nil || before.queued == 0 {
			return FixedAdmissionTicket{}, false, err
		}
		page, err := q.readPage(ctx, runner, 0)
		if err == nil {
			first := page.Entries[0]
			ticket, start, err := q.readCurrent(ctx, runner, first.RunID)
			if err == nil && start == page.First && ticket.Sequence == first.Sequence && ticket.State == FixedAdmissionQueued {
				return ticket, true, nil
			}
			if err != nil && !errors.Is(err, gocql.ErrNotFound) {
				return FixedAdmissionTicket{}, false, err
			}
		} else if !errors.Is(err, gocql.ErrNotFound) {
			return FixedAdmissionTicket{}, false, err
		}
		after, err := q.readHead(ctx, runner)
		if err != nil {
			return FixedAdmissionTicket{}, false, err
		}
		if before.version == after.version {
			return FixedAdmissionTicket{}, false, errFixedAdmissionCorrupt
		}
	}
	return FixedAdmissionTicket{}, false, ErrFixedAdmissionConflict
}

func TestScyllaExecutionFixedAdmissionFIFOOperationRowV2AutoCompatibilityRF3(t *testing.T) {
	f := testFixedAdmissionCoordinatorWithReplication(t, 3)
	ctx, writer, peer := openFIFOOperationV2Fixture(t, f.ctx, f.first.queue.session, f.keyspace)
	legacy := peer.FixedAdmissionQueue
	writer.fenced, peer.fenced = true, true
	const runner = coordinatorRunner
	const firstEpoch int64 = 1
	coordinator := &FixedAdmissionCoordinator{queue: writer.FixedAdmissionQueue, runs: f.first.runs}
	otherCoordinator := &FixedAdmissionCoordinator{queue: peer.FixedAdmissionQueue, runs: f.peer.runs}
	historical := withProjectAutoRunner(domain.Run{ID: fixedAdmissionTestRun(t, "legacy-auto-history")}, runner)
	_, legacyHeld, err := coordinator.reserveProjectAuto(ctx, historical, firstEpoch, 1)
	if err != nil || !verifyRunTicket(legacyHeld, FixedAdmissionHeld) {
		t.Fatalf("fixture could not reserve a historical Auto slot: %+v, err=%v", legacyHeld, err)
	}
	legacyRetired, err := legacy.fenceProjectAuto(ctx, runner, historical.ID, firstEpoch)
	if err != nil || !verifyRunTicket(legacyRetired.released, FixedAdmissionReleased) {
		t.Fatalf("fixture could not drain legacy Auto history: %+v, err=%v", legacyRetired, err)
	}
	startingHead, err := legacy.readHead(ctx, runner)
	if err != nil {
		t.Fatal(err)
	}
	if applied, err := writer.activateFence(ctx, runner, startingHead); !applied || err != nil {
		t.Fatalf("activate packed Runner queue after legacy retirement: applied=%t, err=%v", applied, err)
	}

	fixedProposal, dispatch := projectAutoProposal("packed-fixed-precedence", f.actor, false)
	fixed, created, err := f.first.runs.CreateFixedAdmissionRun(ctx, fixedProposal, dispatch)
	if err != nil || !created || fixed.QueueEnteredAt.IsZero() {
		t.Fatalf("create the original fixed command for FIFO ordering: id=%q, created=%t, err=%v", fixed.ID, created, err)
	}
	head, err := writer.readHead(ctx, runner)
	if err != nil {
		t.Fatal(err)
	}
	appendBatch, tickets, err := writer.planAppend(ctx, runner, head, []fixedAdmissionEnqueueEntry{
		{runID: fixed.ID, op: fifoOpV2InitialOperation(fixed.ID)},
	})
	if err != nil || len(tickets) != 1 {
		t.Fatalf("append the immutable fixed ticket: tickets=%+v, err=%v", tickets, err)
	}
	writer.execute(t, appendBatch, true)
	fixedTicket := tickets[0]
	if got, found, err := peer.Head(ctx, runner); err != nil || !found || got != fixedTicket {
		t.Fatalf("packed fixed head could not be verified by the peer: found=%t, err=%v", found, err)
	}

	late := withProjectAutoRunner(domain.Run{ID: fixedAdmissionTestRun(t, "packed-auto-later"), QueueEnteredAt: fixed.QueueEnteredAt.Add(time.Second)}, runner)
	if _, _, err := coordinator.reserveProjectAutoWithView(ctx, writer, late, firstEpoch, 1); !errors.Is(err, ErrFixedAdmissionNotHead) {
		t.Fatalf("younger Auto placement may not pass the older fixed command: %v", err)
	}
	if _, _, found, err := peer.readReceiptRow(ctx, runner, fixedAdmissionAutoFenceKind, firstEpoch, late.ID); err != nil || found {
		t.Fatalf("denied placement left an epoch fence: found=%t, err=%v", found, err)
	}
	early := withProjectAutoRunner(domain.Run{ID: fixedAdmissionTestRun(t, "packed-auto-earlier"), QueueEnteredAt: fixed.QueueEnteredAt.Add(-time.Second)}, runner)
	queued, held, err := coordinator.reserveProjectAutoWithView(ctx, writer, early, firstEpoch, 1)
	if err != nil || !verifyRunTicket(queued, FixedAdmissionQueued) || !verifyRunTicket(held, FixedAdmissionHeld) ||
		!relatedRunTicket(queued, held, 1) || held.Sequence != fixedTicket.Sequence+1 || held.Epoch != firstEpoch {
		t.Fatalf("older Auto placement did not share the packed Runner head: queued=%+v, held=%+v, err=%v", queued, held, err)
	}
	replayedQueued, replayedHeld, err := otherCoordinator.reserveProjectAutoWithView(ctx, peer, early, firstEpoch, 1)
	if err != nil || replayedQueued != queued || replayedHeld != held {
		t.Fatalf("lost reservation acknowledgement changed the original result: queued=%+v, held=%+v, err=%v", replayedQueued, replayedHeld, err)
	}
	slots, cursor, err := peer.listCompatibleWorkerCandidates(ctx, runner, 0, 2)
	if err != nil || len(slots) != 1 || slots[0] != held || cursor != held.Sequence {
		t.Fatalf("version-aware Worker cannot verify Auto epoch: slots=%+v, cursor=%d, err=%v", slots, cursor, err)
	}
	if _, _, err := coordinator.reserveProjectAutoWithView(ctx, writer, late, firstEpoch, 1); !errors.Is(err, ErrFixedAdmissionAtCapacity) {
		t.Fatalf("Auto placement ignored another Auto slot on the same packed Runner: %v", err)
	}
	if _, _, err := peer.planTransitionWithLimit(ctx, fixedTicket, FixedAdmissionHeld, fixedAdmissionTestOperation(t), 1); !errors.Is(err, ErrFixedAdmissionAtCapacity) {
		t.Fatalf("packed fixed placement ignored an Auto slot on the same Runner: %v", err)
	}
	if _, found, err := legacy.ReadTicket(ctx, runner, early.ID); err != nil || found {
		t.Fatalf("old Worker reader can verify a new Auto current ticket: found=%t, err=%v", found, err)
	}
	if slots, cursor, err := legacy.ListHeld(ctx, runner, 0, 2); err != nil || len(slots) != 0 || cursor != held.Sequence {
		t.Fatalf("old Worker received a new Auto candidate: slots=%+v, cursor=%d, err=%v", slots, cursor, err)
	}
	if _, _, err := writer.planAppend(ctx, runner, head, []fixedAdmissionEnqueueEntry{{runID: early.ID, op: fifoOpV2InitialOperation(early.ID)}}); !errors.Is(err, ErrFixedAdmissionConflict) {
		t.Fatalf("packed fixed path aliased a new Auto current row: %v", err)
	}
	if _, err := legacy.Release(ctx, held, fixedAdmissionTestOperation(t)); !errors.Is(err, errFixedAdmissionCorrupt) {
		t.Fatalf("legacy release crossed a packed queue fence: %v", err)
	}

	retired, err := writer.fenceProjectAutoWithView(ctx, writer, runner, early.ID, firstEpoch)
	if err != nil || retired.queued != queued || retired.held != held || !verifyRunTicket(retired.released, FixedAdmissionReleased) ||
		!relatedRunTicket(held, retired.released, 1) {
		t.Fatalf("format-aware retirement could not release the original Auto slot: %+v, err=%v", retired, err)
	}
	if slots, _, err := peer.listCompatibleWorkerCandidates(ctx, runner, 0, 2); err != nil || len(slots) != 0 {
		t.Fatalf("retired Auto is still a Worker candidate: slots=%+v, err=%v", slots, err)
	}
	if got, found, err := peer.Head(ctx, runner); err != nil || !found || got != fixedTicket {
		t.Fatalf("Auto retirement changed the pending fixed head: found=%t, err=%v", found, err)
	}
	_, next, err := otherCoordinator.reserveProjectAutoWithView(ctx, peer, early, firstEpoch+1, 1)
	if err != nil || next.Epoch != firstEpoch+1 || next.Sequence != held.Sequence+1 || next.OperationID == held.OperationID {
		t.Fatalf("next Auto epoch did not retain increasing sequence and independent receipt: %+v, err=%v", next, err)
	}
	if replayed, err := writer.fenceProjectAutoWithView(ctx, writer, runner, early.ID, firstEpoch); err != nil || replayed != retired {
		t.Fatalf("replaying retirement of old epoch changed its durable receipt: %+v, err=%v", replayed, err)
	}
	if current, found, err := writer.ReadTicket(ctx, runner, early.ID); err != nil || !found || current != next {
		t.Fatalf("old epoch replay modified newer Worker authority: found=%t, err=%v", found, err)
	}
	if _, err := peer.fenceProjectAutoWithView(ctx, peer, runner, early.ID, firstEpoch+1); err != nil {
		t.Fatal(err)
	}
	head, err = writer.readHead(ctx, runner)
	if err != nil || head.occupied != 0 || head.queued != 1 || head.sequence != next.Sequence {
		t.Fatalf("Auto epochs leaked a slot or modified fixed sequence: head=%+v, err=%v", head, err)
	}
	historical.QueueEnteredAt = early.QueueEnteredAt
	_, migrated, err := otherCoordinator.reserveProjectAutoWithView(ctx, peer, historical, firstEpoch+1, 1)
	if err != nil || migrated.Sequence != head.sequence+1 || migrated.Epoch != firstEpoch+1 {
		t.Fatalf("new Auto epoch could not cross from retained legacy history: ticket=%+v, err=%v", migrated, err)
	}
	if legacyCurrent, found, err := legacy.ReadTicket(ctx, runner, historical.ID); err != nil || !found || legacyCurrent != legacyRetired.released {
		t.Fatalf("migrated Auto epoch overwrote original legacy history: ticket=%+v, err=%v", legacyCurrent, err)
	}
	if oldSlots, _, err := legacy.ListHeld(ctx, runner, 0, 2); err != nil || len(oldSlots) != 0 {
		t.Fatalf("legacy Worker could enumerate the relocated epoch: %+v, err=%v", oldSlots, err)
	}
	if got, found, err := writer.ReadTicket(ctx, runner, historical.ID); err != nil || !found || got != migrated {
		t.Fatalf("new reader cannot validate the relocated epoch: %+v, err=%v", got, err)
	}
	if _, err := writer.fenceProjectAutoWithView(ctx, writer, runner, historical.ID, firstEpoch+1); err != nil {
		t.Fatal(err)
	}
	t.Log("fifo-op-v2-auto-compatible fixed_precedence=true older_auto_reserves=true shared_capacity=true exact_auto_replay=true epoch_retirement=true stale_epoch_preserved_current=true legacy_release_rejected=true legacy_auto_index_hidden=true migrated_legacy_epoch_preserves_history=true packed_fixed_rejects_auto_alias=true")
}
