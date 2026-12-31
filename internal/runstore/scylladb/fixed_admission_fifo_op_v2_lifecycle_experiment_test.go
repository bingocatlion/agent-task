// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"testing"

	"github.com/gocql/gocql"
)

func (q fifoOpV2Queue) listCompatibleWorkerCandidates(ctx context.Context, runner string, after int64, limit int) ([]FixedAdmissionTicket, int64, error) {
	return q.FixedAdmissionQueue.listHeld(ctx, runner, after, limit, func(ctx context.Context, runner, runID string) (FixedAdmissionTicket, bool, error) {
		ticket, _, err := q.readCurrent(ctx, runner, runID)
		if errors.Is(err, gocql.ErrNotFound) {
			return FixedAdmissionTicket{}, false, nil
		}
		return ticket, err == nil, err
	})
}

func TestScyllaExecutionFixedAdmissionFIFOOperationRowV2LifecycleRF3(t *testing.T) {
	ctx, writer, legacy := fifoOpV2Fixture(t)
	peer := legacy
	writer.fenced, peer.fenced = true, true

	t.Run("drained-legacy-history-cannot-alias-an-eight-ticket-batch", func(t *testing.T) {
		const runner = "v2-lifecycle-retain-legacy-history"
		canonical := fixedAdmissionTestRun(t, "historical-canonical")
		noncanonical := fixedAdmissionTestRun(t, "historical-random-operation")
		history := make(map[string]FixedAdmissionTicket)
		for run, op := range map[string]gocql.UUID{
			canonical:    fifoOpV2InitialOperation(canonical),
			noncanonical: fixedAdmissionTestOperation(t),
		} {
			initial, err := legacy.Enqueue(ctx, runner, run, op)
			if err != nil {
				t.Fatal(err)
			}
			terminal, err := legacy.Reject(ctx, initial, fixedAdmissionTestOperation(t))
			if err != nil {
				t.Fatal(err)
			}
			if err := legacy.AckPending(ctx, terminal); err != nil {
				t.Fatal(err)
			}
			history[run] = terminal
		}
		drained, err := legacy.readHead(ctx, runner)
		if err != nil {
			t.Fatal(err)
		}
		if applied, err := writer.activateFence(ctx, runner, drained); err != nil || !applied {
			t.Fatalf("activate after history was drained: applied=%t, err=%v", applied, err)
		}
		head, err := writer.readHead(ctx, runner)
		if err != nil {
			t.Fatal(err)
		}
		clean := fifoOpV2Entries(t, "v2-lifecycle-clean")
		for _, run := range []string{canonical, noncanonical} {
			actual, page, err := peer.readCurrent(ctx, runner, run)
			if err != nil || page != 0 || actual != history[run] {
				t.Fatalf("read exact legacy terminal ticket through V2: got=%+v, page=%d, err=%v", actual, page, err)
			}
			aliased := append([]fixedAdmissionEnqueueEntry(nil), clean...)
			aliased[3] = fixedAdmissionEnqueueEntry{runID: run, op: fifoOpV2InitialOperation(run)}
			batch, _, err := writer.planAppend(ctx, runner, head, aliased)
			if batch != nil || !errors.Is(err, ErrFixedAdmissionConflict) {
				t.Fatalf("legacy alias was offered to the batch: err=%v", err)
			}
		}
		unchanged, err := peer.readHead(ctx, runner)
		if err != nil || unchanged != head {
			t.Fatalf("alias changed the active head: %+v, %v", unchanged, err)
		}
		batch, tickets, err := writer.planAppend(ctx, runner, head, clean)
		if err != nil || len(batch.Entries) != fifoOpV2MaxCQL || len(tickets) != fifoOpV2Width {
			t.Fatalf("clean eight-ticket batch after history: %v", err)
		}
		writer.execute(t, batch, true)
		for i, ticket := range tickets {
			want := drained.sequence + int64(i+1)
			if ticket.Sequence != want {
				t.Fatalf("sequence after draining history: got=%d want=%d", ticket.Sequence, want)
			}
			persisted, _, err := peer.readCurrent(ctx, runner, clean[i].runID)
			if err != nil || persisted != ticket {
				t.Fatalf("peer reads the exact current ticket: %+v, %v", persisted, err)
			}
		}
		t.Log("fifo-op-v2-lifecycle legacy_terminal_reads_preserved=true canonical_and_noncanonical_aliases_rejected=true same_partition_legacy_lookup=true clean_batch_statements=10 eight_sequences_preserved=true")
	})

	t.Run("release-reconciles-the-original-receipt-and-clears-the-worker-slot", func(t *testing.T) {
		const runner = "v2-lifecycle-release"
		if applied, err := writer.activateFence(ctx, runner, fixedAdmissionHead{}); err != nil || !applied {
			t.Fatalf("activate fresh queue: applied=%t, err=%v", applied, err)
		}
		head, err := writer.readHead(ctx, runner)
		if err != nil {
			t.Fatal(err)
		}
		batch, initial, err := writer.planAppend(ctx, runner, head, fifoOpV2Entries(t, "v2-lifecycle-release"))
		if err != nil {
			t.Fatal(err)
		}
		writer.execute(t, batch, true)
		hold, held, err := peer.planTransition(ctx, initial[0], FixedAdmissionHeld, fixedAdmissionTestOperation(t))
		if err != nil {
			t.Fatal(err)
		}
		peer.execute(t, hold, true)
		legacySlots, legacyCursor, err := legacy.ListHeld(ctx, runner, 0, 1)
		if err != nil || len(legacySlots) != 0 || legacyCursor != held.Sequence {
			t.Fatalf("legacy Worker must advance past the unresolvable held ticket: slots=%+v, cursor=%d, err=%v", legacySlots, legacyCursor, err)
		}
		slots, newCursor, err := writer.listCompatibleWorkerCandidates(ctx, runner, 0, 1)
		if err != nil || len(slots) != 1 || slots[0] != held || newCursor != held.Sequence {
			t.Fatalf("peer reads the exact held index entry: %+v, %v", slots, err)
		}
		pending, err := writer.Pending(ctx, runner, 1)
		if err != nil || len(pending) != 1 || pending[0] != held {
			t.Fatalf("peer reads the held pending transition: %+v, %v", pending, err)
		}
		if _, found, err := legacy.ReadTicket(ctx, runner, held.RunID); err != nil || found {
			t.Fatalf("legacy reader can resolve a new worker grant: found=%t, err=%v", found, err)
		}
		if _, err := legacy.Release(ctx, held, fixedAdmissionTestOperation(t)); !errors.Is(err, errFixedAdmissionCorrupt) {
			t.Fatalf("legacy release crossed the format fence: %v", err)
		}
		op := fixedAdmissionTestOperation(t)
		release, settled, err := writer.planTransition(ctx, held, FixedAdmissionReleased, op)
		if err != nil {
			t.Fatal(err)
		}
		stale, _, err := peer.planTransition(ctx, held, FixedAdmissionReleased, op)
		if err != nil {
			t.Fatal(err)
		}
		// Ignore the direct result and prove settlement from an independent session.
		writer.execute(t, release, true)
		peer.execute(t, stale, false)
		proof := fixedAdmissionEvidence{Ticket: settled, PreviousOperationID: held.OperationID}
		if applied, err := peer.confirmAdmissionOperation(ctx, proof); err != nil || !applied {
			t.Fatalf("lost release acknowledgement was not recovered: applied=%t, err=%v", applied, err)
		}
		if err := legacy.AckPending(ctx, held); err != nil {
			t.Fatal(err)
		}
		pending, err = peer.Pending(ctx, runner, 1)
		if err != nil || len(pending) != 1 || pending[0] != settled {
			t.Fatalf("stale acknowledgement removed the release: %+v, %v", pending, err)
		}
		if err := peer.AckPending(ctx, settled); err != nil {
			t.Fatal(err)
		}
		pending, err = writer.Pending(ctx, runner, 1)
		if err != nil || len(pending) != 0 {
			t.Fatalf("release pending row was not removed: %+v, %v", pending, err)
		}
		slots, _, err = peer.listCompatibleWorkerCandidates(ctx, runner, 0, 1)
		if err != nil || len(slots) != 0 {
			t.Fatalf("release left a worker slot: %+v, %v", slots, err)
		}
		head, err = peer.readHead(ctx, runner)
		if err != nil || head.occupied != 0 || head.queued != fifoOpV2Width-1 {
			t.Fatalf("release modified unrelated queue accounting: %+v, %v", head, err)
		}
		final, _, err := peer.readCurrent(ctx, runner, held.RunID)
		if err != nil || final != settled {
			t.Fatalf("released current ticket differs: %+v, %v", final, err)
		}
		original, found, err := legacy.ReadOperation(ctx, runner, initial[0].OperationID)
		if err != nil || !found || original != initial[0] {
			t.Fatalf("release changed immutable initial receipt: found=%t, %+v, %v", found, original, err)
		}
		t.Log("fifo-op-v2-lifecycle legacy_worker_slot_hidden=true exact_new_worker_slot_visible=true release_ack_recovered=true stale_release_cas_rejected=true held_index_cleared=true stale_pending_ack_preserved_release=true drained_slot_count_verified=true initial_receipt_unchanged=true")
	})
}
