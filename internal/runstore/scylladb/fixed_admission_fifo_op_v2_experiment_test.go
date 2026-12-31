// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/gocql/gocql"
)

// This isolated queue uses the existing operation-row key and its immutable
// receipt. Only its extra columns represent the mutable current ticket.
const (
	fifoOpV2Width    = 8
	fifoOpV2PageKind = 20
	fifoOpV2MaxCQL   = 10
)

type fifoOpV2Locator struct {
	Sequence int64
	RunID    string
}

type fifoOpV2Page struct {
	First   int64
	Version int64
	Entries []fifoOpV2Locator
}

type fifoOpV2Queue struct {
	*FixedAdmissionQueue
	fenced bool
}

func fifoOpV2InitialOperation(runID string) gocql.UUID {
	return admissionOperation(runID, 0, "enqueue")
}

func (q fifoOpV2Queue) planAppend(ctx context.Context, runner string, current fixedAdmissionHead,
	entries []fixedAdmissionEnqueueEntry,
) (*gocql.Batch, []FixedAdmissionTicket, error) {
	width := int64(len(entries))
	if width < 1 || width > fifoOpV2Width || fixedEnqueueHeadAtLimit(current, width) {
		return nil, nil, errFixedAdmissionInvalid
	}
	if q.fenced {
		if err := q.checkLegacyTicketAliases(ctx, runner, entries); err != nil {
			return nil, nil, err
		}
	}
	first := current.sequence + 1
	next := current
	next.version += width
	next.sequence += width
	next.queued += width
	batch := q.admissionBatch(ctx)
	if err := q.writeAdmissionHead(batch, runner, current, next); err != nil {
		return nil, nil, err
	}
	seen := make(map[gocql.UUID]bool, len(entries))
	tickets := make([]FixedAdmissionTicket, 0, len(entries))
	locators := make([]fifoOpV2Locator, 0, len(entries))
	for index, entry := range entries {
		if !validFixedAdmissionScope(runner, entry.runID) || entry.op != fifoOpV2InitialOperation(entry.runID) || seen[entry.op] {
			return nil, nil, ErrFixedAdmissionConflict
		}
		seen[entry.op] = true
		ticket := FixedAdmissionTicket{RunnerID: runner, RunID: entry.runID, Sequence: first + int64(index),
			Epoch: 1, Version: 1, State: FixedAdmissionQueued, OperationID: entry.op}
		immutable, err := json.Marshal(fixedAdmissionEvidence{Ticket: ticket})
		if err != nil {
			return nil, nil, err
		}
		mutable, err := json.Marshal(ticket)
		if err != nil {
			return nil, nil, err
		}
		batch.Query("INSERT INTO "+q.table+
			" (runner_id,kind,sequence,run_id,version,receipt,ticket_version,current_ticket,page_first_seq) VALUES (?,?,0,?,?,?,?,?,?) IF NOT EXISTS",
			runner, fixedAdmissionOperationKind, entry.op.String(), ticket.Version, immutable, ticket.Version, mutable, first)
		tickets = append(tickets, ticket)
		locators = append(locators, fifoOpV2Locator{Sequence: ticket.Sequence, RunID: ticket.RunID})
	}
	page, err := json.Marshal(locators)
	if err != nil {
		return nil, nil, err
	}
	batch.Query("INSERT INTO "+q.table+" (runner_id,kind,sequence,run_id,version,receipt) VALUES (?,?,?,'',?,?) IF NOT EXISTS",
		runner, fifoOpV2PageKind, first, next.version, page)
	return batch, tickets, nil
}

// Activation fences old appends after a zero-load drain. Existing V1 ticket
// rows stay readable and must prevent an alias with a different initial
// operation. This is one same-partition read for the entire eight-row batch.
func (q fifoOpV2Queue) checkLegacyTicketAliases(ctx context.Context, runner string, entries []fixedAdmissionEnqueueEntry) error {
	args := []any{runner, fixedAdmissionTicketKind}
	for _, entry := range entries {
		args = append(args, entry.runID)
	}
	stmt := "SELECT run_id FROM " + q.table + " WHERE runner_id=? AND kind=? AND sequence=0 AND run_id IN (?" +
		strings.Repeat(",?", len(entries)-1) + ") LIMIT 1"
	var oldRun string
	err := q.query(ctx, stmt, args...).Consistency(gocql.LocalQuorum).Scan(&oldRun)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return ErrFixedAdmissionConflict
}

func (q fifoOpV2Queue) readCurrent(ctx context.Context, runner, runID string) (FixedAdmissionTicket, int64, error) {
	initialOp := fifoOpV2InitialOperation(runID)
	stmt := "SELECT version,receipt,ticket_version,current_ticket,page_first_seq FROM " + q.table +
		" WHERE runner_id=? AND kind=? AND sequence=0 AND run_id=?"
	var firstVersion, version, page int64
	var rawFirst, rawCurrent []byte
	err := q.query(ctx, stmt, runner, fixedAdmissionOperationKind, initialOp.String()).Consistency(gocql.LocalSerial).
		Scan(&firstVersion, &rawFirst, &version, &rawCurrent, &page)
	if q.fenced && errors.Is(err, gocql.ErrNotFound) {
		return q.readLegacyCurrent(ctx, runner, runID)
	}
	if err != nil {
		return FixedAdmissionTicket{}, 0, err
	}
	firstProof, err := decodeFixedAdmissionOperation(rawFirst, runner, initialOp, firstVersion)
	if err != nil {
		return FixedAdmissionTicket{}, 0, err
	}
	initial, err := checkFixedEnqueueReplay(firstProof, runID, nil)
	if err != nil {
		return FixedAdmissionTicket{}, 0, err
	}
	if q.fenced && version == 0 && page == 0 && len(rawCurrent) == 0 {
		legacy, _, err := q.readLegacyCurrent(ctx, runner, runID)
		if err != nil {
			return FixedAdmissionTicket{}, 0, err
		}
		if legacy.Sequence != initial.Sequence || legacy.Epoch != initial.Epoch {
			return FixedAdmissionTicket{}, 0, errFixedAdmissionCorrupt
		}
		return legacy, 0, nil
	}
	current, err := decodeFixedAdmissionTicket(rawCurrent, runner, runID, version)
	if err != nil {
		return FixedAdmissionTicket{}, 0, err
	}
	if current.Sequence != initial.Sequence || current.Epoch != initial.Epoch || page <= 0 || page > initial.Sequence ||
		initial.Sequence-page >= fifoOpV2Width {
		return FixedAdmissionTicket{}, 0, errFixedAdmissionCorrupt
	}
	return current, page, nil
}

func (q fifoOpV2Queue) readLegacyCurrent(ctx context.Context, runner, runID string) (FixedAdmissionTicket, int64, error) {
	ticket, found, err := q.FixedAdmissionQueue.ReadTicket(ctx, runner, runID)
	if err != nil {
		return FixedAdmissionTicket{}, 0, err
	}
	if !found {
		return FixedAdmissionTicket{}, 0, gocql.ErrNotFound
	}
	if ticket.State == FixedAdmissionRejected || ticket.State == FixedAdmissionReleased {
		return ticket, 0, nil
	}
	// Active tickets in the legacy row format are supported only for Auto.
	// The immutable epoch receipts and reservation fence identify the slot.
	if ticket.State != FixedAdmissionHeld || ticket.OperationID != admissionOperation(runID, ticket.Epoch, "project-auto-hold") {
		return FixedAdmissionTicket{}, 0, errFixedAdmissionCorrupt
	}
	_, fence, found, err := q.readReceiptRow(ctx, runner, fixedAdmissionAutoFenceKind, ticket.Epoch, runID)
	if err != nil {
		return FixedAdmissionTicket{}, 0, err
	}
	if !found || fence != projectAutoRunnerReserved {
		return FixedAdmissionTicket{}, 0, errFixedAdmissionCorrupt
	}
	_, held, err := q.readProjectAutoReservation(ctx, runner, runID, ticket.Epoch)
	if err != nil {
		return FixedAdmissionTicket{}, 0, err
	}
	if held != ticket {
		return FixedAdmissionTicket{}, 0, errFixedAdmissionCorrupt
	}
	return ticket, 0, nil
}

func (q fifoOpV2Queue) readPage(ctx context.Context, runner string, first int64) (fifoOpV2Page, error) {
	var page fifoOpV2Page
	var payload []byte
	stmt := "SELECT sequence,version,receipt FROM " + q.table + " WHERE runner_id=? AND kind=?"
	args := []any{runner, fifoOpV2PageKind}
	if first == 0 {
		stmt += " LIMIT 1"
	} else {
		stmt += " AND sequence=? AND run_id=''"
		args = append(args, first)
	}
	if err := q.query(ctx, stmt, args...).Consistency(gocql.LocalSerial).Scan(&page.First, &page.Version, &payload); err != nil {
		return page, err
	}
	if err := json.Unmarshal(payload, &page.Entries); err != nil || page.Version <= 0 || page.First <= 0 ||
		len(page.Entries) == 0 || len(page.Entries) > fifoOpV2Width {
		return page, errFixedAdmissionCorrupt
	}
	for i, locator := range page.Entries {
		if locator.Sequence < page.First || locator.Sequence-page.First >= fifoOpV2Width ||
			!validFixedAdmissionScope(runner, locator.RunID) || i > 0 && page.Entries[i-1].Sequence >= locator.Sequence {
			return page, errFixedAdmissionCorrupt
		}
	}
	return page, nil
}

func (q fifoOpV2Queue) planTransition(ctx context.Context, ticket FixedAdmissionTicket, to string,
	op gocql.UUID,
) (*gocql.Batch, FixedAdmissionTicket, error) {
	return q.planTransitionWithLimit(ctx, ticket, to, op, 0)
}

func (q fifoOpV2Queue) planTransitionWithLimit(ctx context.Context, ticket FixedAdmissionTicket, to string,
	op gocql.UUID, limit int,
) (*gocql.Batch, FixedAdmissionTicket, error) {
	runner := ticket.RunnerID
	queued := verifyRunTicket(ticket, FixedAdmissionQueued) && (to == FixedAdmissionHeld || to == FixedAdmissionRejected)
	release := verifyRunTicket(ticket, FixedAdmissionHeld) && to == FixedAdmissionReleased
	if (!queued && !release) || op == (gocql.UUID{}) || op == ticket.OperationID {
		return nil, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
	}
	head, err := q.readHead(ctx, runner)
	if err != nil {
		return nil, FixedAdmissionTicket{}, err
	}
	current, first, err := q.readCurrent(ctx, runner, ticket.RunID)
	if err != nil || current != ticket || first <= 0 {
		return nil, FixedAdmissionTicket{}, errors.Join(ErrFixedAdmissionConflict, err)
	}
	next := head
	next.version++
	batch := q.admissionBatch(ctx)
	if queued {
		if to == FixedAdmissionHeld && (head.occupied == math.MaxInt32 || limit > 0 && head.occupied >= limit) {
			return nil, FixedAdmissionTicket{}, ErrFixedAdmissionAtCapacity
		}
		if head.queued <= 0 {
			return nil, FixedAdmissionTicket{}, errFixedAdmissionCorrupt
		}
		if err := q.unlinkFencedPage(ctx, batch, ticket, first, next.version, to == FixedAdmissionHeld); err != nil {
			return nil, FixedAdmissionTicket{}, err
		}
		next.queued--
		if to == FixedAdmissionHeld {
			next.occupied++
		}
	} else {
		if head.occupied <= 0 {
			return nil, FixedAdmissionTicket{}, errFixedAdmissionCorrupt
		}
		next.occupied--
	}
	if err := q.writeAdmissionHead(batch, runner, head, next); err != nil {
		return nil, FixedAdmissionTicket{}, err
	}
	updated := ticket
	updated.Version, updated.State, updated.OperationID = ticket.Version+1, to, op
	payload, err := json.Marshal(updated)
	if err != nil {
		return nil, FixedAdmissionTicket{}, err
	}
	proof, err := json.Marshal(fixedAdmissionEvidence{Ticket: updated, PreviousOperationID: ticket.OperationID})
	if err != nil {
		return nil, FixedAdmissionTicket{}, err
	}
	batch.Query("UPDATE "+q.table+" SET ticket_version=?,current_ticket=? WHERE runner_id=? AND kind=? AND sequence=0 AND run_id=? IF ticket_version=?",
		updated.Version, payload, runner, fixedAdmissionOperationKind, fifoOpV2InitialOperation(ticket.RunID).String(), ticket.Version)
	insert := "INSERT INTO " + q.table + " (runner_id,kind,sequence,run_id,version,receipt) VALUES (?,?,?,?,?,?)"
	batch.Query(insert+" IF NOT EXISTS", runner, fixedAdmissionOperationKind, int64(0), op.String(), updated.Version, proof)
	batch.Query(insert, runner, fixedAdmissionPendingKind, updated.Sequence, updated.RunID, updated.Version, payload)
	if to == FixedAdmissionHeld {
		batch.Query(insert, runner, fixedAdmissionHeldKind, updated.Sequence, updated.RunID, updated.Version, payload)
	}
	if release {
		batch.Query("DELETE FROM "+q.table+" WHERE runner_id=? AND kind=? AND sequence=? AND run_id=? IF version=?",
			runner, fixedAdmissionHeldKind, ticket.Sequence, ticket.RunID, ticket.Version)
	}
	return batch, updated, nil
}

func (q fifoOpV2Queue) unlinkFencedPage(ctx context.Context, batch *gocql.Batch, ticket FixedAdmissionTicket,
	first, nextVersion int64, reserve bool,
) error {
	runner := ticket.RunnerID
	page, err := q.readPage(ctx, runner, first)
	if err != nil {
		return err
	}
	locator := fifoOpV2Locator{Sequence: ticket.Sequence, RunID: ticket.RunID}
	index := slices.Index(page.Entries, locator)
	if index < 0 {
		return errFixedAdmissionCorrupt
	}
	if reserve {
		oldest, err := q.readPage(ctx, runner, 0)
		if err != nil {
			return err
		}
		if oldest.Entries[0] != locator {
			return ErrFixedAdmissionNotHead
		}
	}
	page.Entries = slices.Delete(page.Entries, index, index+1)
	if len(page.Entries) == 0 {
		batch.Query("DELETE FROM "+q.table+" WHERE runner_id=? AND kind=? AND sequence=? AND run_id='' IF version=?",
			runner, fifoOpV2PageKind, page.First, page.Version)
		return nil
	}
	payload, err := json.Marshal(page.Entries)
	if err != nil {
		return err
	}
	batch.Query("UPDATE "+q.table+" SET version=?,receipt=? WHERE runner_id=? AND kind=? AND sequence=? AND run_id='' IF version=?",
		nextVersion, payload, runner, fifoOpV2PageKind, page.First, page.Version)
	return nil
}

func (q fifoOpV2Queue) execute(t *testing.T, batch *gocql.Batch, wantApplied bool) {
	t.Helper()
	if len(batch.Entries) > fifoOpV2MaxCQL {
		t.Fatalf("V2 built %d statements", len(batch.Entries))
	}
	applied, err := q.executeAdmissionBatchCAS(batch)
	if err != nil || applied != wantApplied {
		t.Fatalf("V2 CAS applied=%t want=%t err=%v", applied, wantApplied, err)
	}
}

func fifoOpV2Fixture(t *testing.T) (context.Context, fifoOpV2Queue, fifoOpV2Queue) {
	t.Helper()
	ctx, coordinator, keyspace := testScyllaCatalogWithReplication(t, 3)
	config := testScyllaConnection(t, keyspace)
	rows := coordinator.QueryWithContext(ctx, "SELECT data_center FROM system.peers").Consistency(gocql.One).Iter()
	var dc string
	var peers int
	for rows.Scan(&dc) {
		if dc == config.DataCenter {
			peers++
		}
	}
	if err := rows.Close(); err != nil || peers != 2 {
		t.Fatalf("expected three members in one Scylla DC: peers=%d err=%v", peers, err)
	}
	return openFIFOOperationV2Fixture(t, ctx, coordinator, keyspace)
}

func openFIFOOperationV2Fixture(t *testing.T, ctx context.Context, coordinator *gocql.Session, keyspace string) (context.Context, fifoOpV2Queue, fifoOpV2Queue) {
	t.Helper()
	config := testScyllaConnection(t, keyspace)
	table := qualifiedTable(keyspace, "fifo_exact_operation_v2")
	ddl := "CREATE TABLE " + table + " (runner_id text,kind int,sequence bigint,run_id text,version bigint,next_seq bigint," +
		"occupied int,receipt blob,current_ticket blob,ticket_version bigint,page_first_seq bigint," +
		"PRIMARY KEY ((runner_id),kind,sequence,run_id))"
	if err := coordinator.QueryWithContext(ctx, ddl).Exec(); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.AwaitSchemaAgreement(ctx); err != nil {
		t.Fatal(err)
	}
	peer, err := OpenConnection(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	return ctx, fifoOpV2Queue{FixedAdmissionQueue: &FixedAdmissionQueue{session: coordinator, table: table, heldIndex: true}},
		fifoOpV2Queue{FixedAdmissionQueue: &FixedAdmissionQueue{session: peer, table: table, heldIndex: true}}
}

func fifoOpV2Entries(t *testing.T, prefix string) []fixedAdmissionEnqueueEntry {
	t.Helper()
	var entries []fixedAdmissionEnqueueEntry
	for i := range fifoOpV2Width {
		runID := fixedAdmissionTestRun(t, fmt.Sprintf("%s-%d", prefix, i))
		entries = append(entries, fixedAdmissionEnqueueEntry{runID: runID, op: fifoOpV2InitialOperation(runID)})
	}
	return entries
}

func TestScyllaExecutionFixedAdmissionFIFOOperationRowV2RF3(t *testing.T) {
	ctx, writer, peer := fifoOpV2Fixture(t)
	t.Run("ten-statements-and-exact-recovery", func(t *testing.T) {
		const runner = "v2-exact-recovery"
		firstEntries := fifoOpV2Entries(t, "v2-recovery-first")
		batch, want, err := writer.planAppend(ctx, runner, fixedAdmissionHead{}, firstEntries)
		if err != nil || len(batch.Entries) != fifoOpV2MaxCQL {
			t.Fatalf("eight V2 tickets must fit one head plus one page and eight operation rows: %v", err)
		}
		// Discard the successful CAS result. A separate session recovers
		// each receipt without executing the lost write a second time.
		writer.execute(t, batch, true)
		for i, expected := range want {
			proof, found, err := peer.ReadOperation(ctx, runner, expected.OperationID)
			if err != nil || !found || proof != expected {
				t.Fatalf("recovered operation %d differs: found=%t err=%v", i, found, err)
			}
			current, page, err := peer.readCurrent(ctx, runner, expected.RunID)
			if err != nil || current != expected || page != 1 {
				t.Fatalf("recovered current ticket %d differs: page=%d err=%v", i, page, err)
			}
		}
		t.Log("fifo-op-v2 width=8 statements=10 fifo_pages=1 lost_ack_receipts=8")

		head, err := writer.readHead(ctx, runner)
		if err != nil {
			t.Fatal(err)
		}
		more := fifoOpV2Entries(t, "v2-recovery-next")
		stale, _, err := writer.planAppend(ctx, runner, head, more)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := peer.planTransition(ctx, want[1], FixedAdmissionHeld, fixedAdmissionTestOperation(t)); !errors.Is(err, ErrFixedAdmissionNotHead) {
			t.Fatalf("peer held out of order: %v", err)
		}
		for index, state := range []string{FixedAdmissionRejected, FixedAdmissionHeld} {
			initial := want[1-index]
			transition, expected, err := peer.planTransition(ctx, initial, state, fixedAdmissionTestOperation(t))
			if err != nil {
				t.Fatal(err)
			}
			peer.execute(t, transition, true)
			current, page, err := writer.readCurrent(ctx, runner, initial.RunID)
			if err != nil || page != 1 || current != expected {
				t.Fatalf("peer transition did not update the exact current ticket: %v", err)
			}
			for _, operation := range []FixedAdmissionTicket{initial, expected} {
				proof, found, err := writer.ReadOperation(ctx, runner, operation.OperationID)
				if err != nil || !found || proof != operation {
					t.Fatalf("peer transition changed immutable proof: found=%t err=%v", found, err)
				}
			}
		}
		writer.execute(t, stale, false)
		if _, found, err := peer.ReadOperation(ctx, runner, more[0].op); err != nil || found {
			t.Fatalf("stale append left a proof: found=%t err=%v", found, err)
		}
		current, err := peer.readHead(ctx, runner)
		if err != nil || current.sequence != 8 || current.queued != 6 || current.occupied != 1 {
			t.Fatalf("unexpected counters after peer cancellation and reservation: %+v err=%v", current, err)
		}
		fresh, extra, err := peer.planAppend(ctx, runner, current, more)
		if err != nil || len(fresh.Entries) != fifoOpV2MaxCQL {
			t.Fatalf("second page exceeded the same statement budget: %v", err)
		}
		peer.execute(t, fresh, true)
		oldest, err := writer.readPage(ctx, runner, 0)
		if err != nil || oldest.Entries[0].Sequence != 3 || oldest.Entries[0].RunID != want[2].RunID ||
			extra[0].Sequence != 9 || extra[7].Sequence != 16 {
			t.Fatalf("peer cancellation or a new page broke FIFO order: %v", err)
		}
		t.Log("fifo-op-v2 peer_nonhead_cancel=true peer_head_reserve=true stale_head_rejected=true initial_proofs_unchanged=true")
	})
	t.Run("exact-operation-alias", func(t *testing.T) {
		const runner = "v2-operation-alias"
		entries := fifoOpV2Entries(t, "v2-operation-alias")
		otherRun := fixedAdmissionTestRun(t, "v1-different-run")
		original, err := writer.Enqueue(ctx, runner, otherRun, entries[3].op)
		if err != nil || original.RunID != otherRun {
			t.Fatalf("could not install independent legacy operation: %v", err)
		}
		head, err := peer.readHead(ctx, runner)
		if err != nil {
			t.Fatal(err)
		}
		batch, _, err := peer.planAppend(ctx, runner, head, entries)
		if err != nil {
			t.Fatal(err)
		}
		peer.execute(t, batch, false)
		canonical, err := writer.readHead(ctx, runner)
		if err != nil || canonical != head {
			t.Fatalf("alias changed the queue head: %+v err=%v", canonical, err)
		}
		if proof, found, err := writer.ReadOperation(ctx, runner, entries[3].op); err != nil || !found || proof != original {
			t.Fatalf("alias changed existing proof: found=%t err=%v", found, err)
		}
		for i, entry := range entries {
			if i == 3 {
				if _, _, err := peer.readCurrent(ctx, runner, entry.runID); !errors.Is(err, ErrFixedAdmissionConflict) {
					t.Fatalf("V2 accepted another run's operation: %v", err)
				}
			} else if _, found, err := peer.ReadOperation(ctx, runner, entry.op); found || err != nil {
				t.Fatalf("alias published one of the other tickets: found=%t err=%v", found, err)
			}
		}
		t.Log("fifo-op-v2 existing_operation_different_run_rejects_whole_batch=true")
	})
	t.Run("legacy-mixed-writers-require-fence", func(t *testing.T) {
		const runner = "v2-fence-required"
		entries := fifoOpV2Entries(t, "v2-fence")
		batch, tickets, err := writer.planAppend(ctx, runner, fixedAdmissionHead{}, entries)
		if err != nil {
			t.Fatal(err)
		}
		writer.execute(t, batch, true)
		if same, err := peer.Enqueue(ctx, runner, tickets[0].RunID, tickets[0].OperationID); err != nil || same != tickets[0] {
			t.Fatalf("legacy exact operation lookup did not retain the V2 proof: %v", err)
		}
		if _, found, err := peer.ReadTicket(ctx, runner, tickets[0].RunID); err != nil || found {
			t.Fatalf("observed unexpected legacy ticket visibility: found=%t err=%v", found, err)
		}
		if _, found, err := peer.Head(ctx, runner); found || !errors.Is(err, errFixedAdmissionCorrupt) {
			t.Fatalf("observed unexpected legacy FIFO visibility: found=%t err=%v", found, err)
		}
		wrongRun := fixedAdmissionTestRun(t, "v2-fence-wrong-run")
		if _, err := peer.Enqueue(ctx, runner, wrongRun, tickets[0].OperationID); !errors.Is(err, ErrFixedAdmissionConflict) {
			t.Fatalf("legacy reused the V2 operation for a different run: %v", err)
		}
		// The unmodified V1 writer can still take a different operation
		// for the same RunID because its per-run table row is absent.
		legacy, err := peer.Enqueue(ctx, runner, tickets[0].RunID, fixedAdmissionTestOperation(t))
		if err != nil || legacy.RunID != tickets[0].RunID || legacy.Sequence != 9 {
			t.Fatalf("could not reproduce unsafe legacy same-run write: %+v err=%v", legacy, err)
		}
		oldestV1, found, err := peer.Head(ctx, runner)
		if err != nil || !found || oldestV1 != legacy {
			t.Fatalf("could not reproduce unsafe V1 head selection: found=%t err=%v", found, err)
		}
		oldestV2, err := writer.readPage(ctx, runner, 0)
		if err != nil || oldestV2.Entries[0].Sequence != 1 || oldestV2.Entries[0].RunID != legacy.RunID {
			t.Fatalf("original V2 page missing during mixed writer counterexample: %v", err)
		}
		t.Log("fifo-op-v2 merge_blocked=true legacy_exact_operation_visible=true legacy_current_ticket_visible=false legacy_skips_older_v2=true legacy_duplicate_run_allowed=true")
	})
}
