// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"

	"github.com/gocql/gocql"
)

// Eight immutable enqueue receipts, one FIFO page and one head CAS fit
// the conditional statement limit in the Runner partition.
const (
	packedAdmissionWidth          = 8
	packedAdmissionPageKind       = 20
	packedAdmissionAutoTicketKind = 21
)

type packedAdmissionHeadPayload struct {
	Queued           int64
	Format           int
	QueuedOperations int64
}

type packedAdmissionLocator struct {
	Sequence int64
	RunID    string
}

type packedAdmissionPage struct {
	First   int64
	Version int64
	Entries []packedAdmissionLocator
}

func packedAdmissionInitialOperation(runID string) gocql.UUID {
	return admissionOperation(runID, 0, "enqueue")
}

func (q *FixedAdmissionQueue) planPackedAdmissionAppend(ctx context.Context, runner string, current fixedAdmissionHead,
	entries []fixedAdmissionEnqueueEntry,
) (*gocql.Batch, []FixedAdmissionTicket, error) {
	width := int64(len(entries))
	if width < 1 || width > packedAdmissionWidth || fixedEnqueueHeadAtLimit(current, width) {
		return nil, nil, errFixedAdmissionInvalid
	}
	if !current.packed {
		return nil, nil, errFixedAdmissionCorrupt
	}
	if err := q.checkPackedAdmissionAliases(ctx, runner, entries); err != nil {
		return nil, nil, err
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
	locators := make([]packedAdmissionLocator, 0, len(entries))
	for index, entry := range entries {
		if !validFixedAdmissionScope(runner, entry.runID) || entry.op != packedAdmissionInitialOperation(entry.runID) || seen[entry.op] {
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
		locators = append(locators, packedAdmissionLocator{Sequence: ticket.Sequence, RunID: ticket.RunID})
	}
	page, err := json.Marshal(locators)
	if err != nil {
		return nil, nil, err
	}
	batch.Query("INSERT INTO "+q.table+" (runner_id,kind,sequence,run_id,version,receipt) VALUES (?,?,?,'',?,?) IF NOT EXISTS",
		runner, packedAdmissionPageKind, first, next.version, page)
	return batch, tickets, nil
}

// Activation fences old appends after a zero-load drain. Existing V1 ticket
// rows stay readable and must prevent an alias with a different initial
// operation. This is one same-partition read for the entire eight-row batch.
func (q *FixedAdmissionQueue) checkPackedAdmissionAliases(ctx context.Context, runner string, entries []fixedAdmissionEnqueueEntry) error {
	args := make([]any, 0, 1+4*len(entries))
	args = append(args, runner)
	for _, entry := range entries {
		args = append(args, fixedAdmissionTicketKind, entry.runID, packedAdmissionAutoTicketKind, entry.runID)
	}
	stmt := "SELECT run_id FROM " + q.table + " WHERE runner_id=? AND (kind,sequence,run_id) IN (" +
		strings.Repeat("(?,0,?),", 2*len(entries)-1) + "(?,0,?)) LIMIT 1"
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

func (q *FixedAdmissionQueue) readPackedAdmissionPage(ctx context.Context, runner string, first int64) (packedAdmissionPage, error) {
	var page packedAdmissionPage
	var payload []byte
	stmt := "SELECT sequence,version,receipt FROM " + q.table + " WHERE runner_id=? AND kind=?"
	args := []any{runner, packedAdmissionPageKind}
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
		len(page.Entries) == 0 || len(page.Entries) > packedAdmissionWidth {
		return page, errFixedAdmissionCorrupt
	}
	for i, locator := range page.Entries {
		if locator.Sequence < page.First || locator.Sequence-page.First >= packedAdmissionWidth ||
			!validFixedAdmissionScope(runner, locator.RunID) || i > 0 && page.Entries[i-1].Sequence >= locator.Sequence {
			return page, errFixedAdmissionCorrupt
		}
	}
	return page, nil
}

func (q *FixedAdmissionQueue) planPackedAdmissionTransition(ctx context.Context, head fixedAdmissionHead,
	ticket FixedAdmissionTicket, first int64, to string, op gocql.UUID, limit int,
) (*gocql.Batch, FixedAdmissionTicket, error) {
	runner := ticket.RunnerID
	queued := verifyRunTicket(ticket, FixedAdmissionQueued) && (to == FixedAdmissionHeld || to == FixedAdmissionRejected)
	release := verifyRunTicket(ticket, FixedAdmissionHeld) && to == FixedAdmissionReleased
	if (!queued && !release) || op == (gocql.UUID{}) || op == ticket.OperationID {
		return nil, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
	}
	if !head.packed || head.version == math.MaxInt64 || first <= 0 {
		return nil, FixedAdmissionTicket{}, errFixedAdmissionCorrupt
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
		if err := q.unlinkPackedAdmissionPage(ctx, batch, ticket, first, next.version, to == FixedAdmissionHeld); err != nil {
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
		updated.Version, payload, runner, fixedAdmissionOperationKind, packedAdmissionInitialOperation(ticket.RunID).String(), ticket.Version)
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

func (q *FixedAdmissionQueue) unlinkPackedAdmissionPage(ctx context.Context, batch *gocql.Batch, ticket FixedAdmissionTicket,
	first, nextVersion int64, reserve bool,
) error {
	runner := ticket.RunnerID
	requestedPage := first
	if reserve {
		requestedPage = 0
	}
	page, err := q.readPackedAdmissionPage(ctx, runner, requestedPage)
	if err != nil {
		return err
	}
	oldest := page.First
	if reserve && oldest != first {
		// Keep corruption detection for an invalid page locator when the
		// ticket is not on the oldest page.
		page, err = q.readPackedAdmissionPage(ctx, runner, first)
		if err != nil {
			return err
		}
	}
	locator := packedAdmissionLocator{Sequence: ticket.Sequence, RunID: ticket.RunID}
	index := slices.Index(page.Entries, locator)
	if index < 0 {
		return errFixedAdmissionCorrupt
	}
	if reserve && (oldest != first || index != 0) {
		return ErrFixedAdmissionNotHead
	}
	page.Entries = slices.Delete(page.Entries, index, index+1)
	if len(page.Entries) == 0 {
		batch.Query("DELETE FROM "+q.table+" WHERE runner_id=? AND kind=? AND sequence=? AND run_id='' IF version=?",
			runner, packedAdmissionPageKind, page.First, page.Version)
		return nil
	}
	payload, err := json.Marshal(page.Entries)
	if err != nil {
		return err
	}
	batch.Query("UPDATE "+q.table+" SET version=?,receipt=? WHERE runner_id=? AND kind=? AND sequence=? AND run_id='' IF version=?",
		nextVersion, payload, runner, packedAdmissionPageKind, page.First, page.Version)
	return nil
}

func (q *FixedAdmissionQueue) decodeAdmissionHead(head fixedAdmissionHead, payload []byte) (fixedAdmissionHead, error) {
	if !q.packedLayout {
		return decodeFixedAdmissionHead(head, payload)
	}
	var marker packedAdmissionHeadPayload
	if err := json.Unmarshal(payload, &marker); err != nil {
		return fixedAdmissionHead{}, errFixedAdmissionCorrupt
	}
	if marker.Format == 0 {
		return decodeFixedAdmissionHead(head, payload)
	}
	if marker.Format != 2 || marker.Queued != -1 || head.sequence < 0 || head.version <= head.sequence ||
		head.occupied < 0 || marker.QueuedOperations < 0 || marker.QueuedOperations > int64(math.MaxInt) ||
		head.sequence-int64(head.occupied) < marker.QueuedOperations {
		return fixedAdmissionHead{}, errFixedAdmissionCorrupt
	}
	head.packed, head.queued = true, marker.QueuedOperations
	return head, nil
}

// ActivatePackedFixedAdmissionRunner requires the audited column release and
// an offline execution platform. Only this Runner's drained queue is changed.
func ActivatePackedFixedAdmissionRunner(ctx context.Context, session *gocql.Session, keyspace, runnerID string) error {
	queue, err := OpenFixedAdmissionQueue(ctx, session, keyspace)
	if err != nil {
		return err
	}
	if !queue.packedLayout || !validRunnerID(runnerID) {
		return errors.New("packed fixed admission requires the upgraded catalog and a valid Runner ID")
	}
	if err := RequireMySQLScyllaRuntimeAllowed(ctx, session, keyspace); err != nil {
		return err
	}
	db := catalogDB{session: session, keyspace: keyspace}
	if err := db.requireExecutionOffline(ctx, "packed fixed admission Runner"); err != nil {
		return err
	}
	return queue.activatePackedRunner(ctx, runnerID)
}

// Activation changes the same head version used by all offers and releases.
// A pending old transition must be resolved before the queue can change layout.
func (q *FixedAdmissionQueue) activatePackedRunner(ctx context.Context, runnerID string) error {
	if !q.packedLayout || !validRunnerID(runnerID) {
		return errFixedAdmissionInvalid
	}
	for range fixedAdmissionCASAttempts {
		current, err := q.readHead(ctx, runnerID)
		if err != nil || current.packed {
			return err
		}
		if current.queued != 0 || current.occupied != 0 || current.version == math.MaxInt64 {
			return ErrFixedAdmissionConflict
		}
		pending, err := q.Pending(ctx, runnerID, 1)
		if err != nil {
			return err
		}
		if len(pending) != 0 {
			return ErrFixedAdmissionConflict
		}
		next := current
		next.packed = true
		next.version++
		batch := q.admissionBatch(ctx)
		if err := q.writeAdmissionHead(batch, runnerID, current, next); err != nil {
			return err
		}
		applied, err := q.executeAdmissionBatchCAS(batch)
		if applied && err == nil {
			return nil
		}
		if err != nil {
			confirm, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
			actual, readErr := q.readHead(confirm, runnerID)
			cancel()
			if readErr == nil && actual.packed {
				return nil // The persisted format is the requested outcome.
			}
			return errors.Join(ErrFixedAdmissionCommitUnknown, err, readErr)
		}
	}
	return ErrFixedAdmissionConflict
}

func (q *FixedAdmissionQueue) readPackedFixedTicket(ctx context.Context, runner, runID string) (FixedAdmissionTicket, int64, error) {
	op := packedAdmissionInitialOperation(runID)
	statement := "SELECT version,receipt,ticket_version,current_ticket,page_first_seq FROM " + q.table +
		" WHERE runner_id=? AND kind=? AND sequence=0 AND run_id=?"
	var version, currentVersion, page int64
	var receipt, current []byte
	if err := q.query(ctx, statement, runner, fixedAdmissionOperationKind, op.String()).Consistency(gocql.LocalSerial).
		Scan(&version, &receipt, &currentVersion, &current, &page); err != nil {
		return FixedAdmissionTicket{}, 0, err
	}
	return decodePackedFixedTicket(runner, runID, version, currentVersion, page, receipt, current)
}

func decodePackedFixedTicket(runner, runID string, version, currentVersion, page int64,
	receipt, current []byte,
) (FixedAdmissionTicket, int64, error) {
	initial, err := decodeFixedAdmissionOperation(receipt, runner, packedAdmissionInitialOperation(runID), version)
	if err != nil || initial.Ticket.RunID != runID || initial.Ticket.State != FixedAdmissionQueued {
		return FixedAdmissionTicket{}, 0, errFixedAdmissionCorrupt
	}
	if currentVersion == 0 && page == 0 && len(current) == 0 {
		return FixedAdmissionTicket{}, 0, gocql.ErrNotFound // Legacy initial receipt.
	}
	ticket, err := decodeFixedAdmissionTicket(current, runner, runID, currentVersion)
	if err != nil || page <= 0 || page > ticket.Sequence || ticket.Sequence-page >= packedAdmissionWidth ||
		ticket.Sequence != initial.Ticket.Sequence || ticket.Epoch != initial.Ticket.Epoch {
		return FixedAdmissionTicket{}, 0, errFixedAdmissionCorrupt
	}
	if ticket.Version == 1 && ticket != initial.Ticket {
		return FixedAdmissionTicket{}, 0, errFixedAdmissionCorrupt
	}
	return ticket, page, nil
}

type currentAdmissionTicket struct {
	ticket    FixedAdmissionTicket
	kind      int
	pageFirst int64
}

// Read all current-ticket shapes in one authoritative Runner-partition read.
// A packed Auto epoch can supersede a retained legacy terminal ticket only.
func (q *FixedAdmissionQueue) readCurrentAdmissionTicket(ctx context.Context, runner, runID string) (currentAdmissionTicket, bool, error) {
	if !validFixedAdmissionScope(runner, runID) {
		return currentAdmissionTicket{}, false, errFixedAdmissionInvalid
	}
	statement := "SELECT kind,version,receipt,ticket_version,current_ticket,page_first_seq FROM " + q.table +
		" WHERE runner_id=? AND (kind,sequence,run_id) IN ((?,0,?),(?,0,?),(?,0,?))"
	rows := q.query(ctx, statement, runner, fixedAdmissionTicketKind, runID, packedAdmissionAutoTicketKind, runID,
		fixedAdmissionOperationKind, packedAdmissionInitialOperation(runID).String()).Consistency(gocql.LocalSerial).Iter()
	var variants admissionTicketVariants
	for {
		var kind int
		var version, currentVersion, page int64
		var receipt, current []byte
		if !rows.Scan(&kind, &version, &receipt, &currentVersion, &current, &page) {
			break
		}
		if err := variants.decode(runner, runID, kind, version, currentVersion, page, receipt, current); err != nil {
			return currentAdmissionTicket{}, false, errors.Join(err, rows.Close())
		}
	}
	if err := rows.Close(); err != nil {
		return currentAdmissionTicket{}, false, catalogFailure(ctx, "could not read ScyllaDB fixed admission ticket variants")
	}
	return q.resolveAdmissionTicketVariants(ctx, runID, variants)
}

type admissionTicketVariants struct {
	legacy, auto, fixed FixedAdmissionTicket
	fixedPage           int64
}

func (v *admissionTicketVariants) decode(runner, runID string, kind int, version, currentVersion, page int64,
	receipt, current []byte,
) error {
	var err error
	switch kind {
	case fixedAdmissionTicketKind:
		v.legacy, err = decodeFixedAdmissionTicket(receipt, runner, runID, version)
	case packedAdmissionAutoTicketKind:
		v.auto, err = decodeFixedAdmissionTicket(receipt, runner, runID, version)
	case fixedAdmissionOperationKind:
		v.fixed, v.fixedPage, err = decodePackedFixedTicket(runner, runID, version, currentVersion, page, receipt, current)
		if errors.Is(err, gocql.ErrNotFound) {
			return nil
		}
	default:
		return errFixedAdmissionCorrupt
	}
	return err
}

func (q *FixedAdmissionQueue) resolveAdmissionTicketVariants(ctx context.Context, runID string,
	variants admissionTicketVariants,
) (currentAdmissionTicket, bool, error) {
	legacy, auto, fixed := variants.legacy, variants.auto, variants.fixed
	if fixed.Version != 0 {
		if legacy.Version != 0 || auto.Version != 0 {
			return currentAdmissionTicket{}, false, errFixedAdmissionCorrupt
		}
		return currentAdmissionTicket{ticket: fixed, kind: fixedAdmissionOperationKind, pageFirst: variants.fixedPage}, true, nil
	}
	if auto.Version != 0 {
		if legacy.Version != 0 && (legacy.State != FixedAdmissionReleased || legacy.Epoch >= auto.Epoch ||
			legacy.OperationID != admissionOperation(runID, legacy.Epoch, "project-auto-unplace")) {
			return currentAdmissionTicket{}, false, errFixedAdmissionCorrupt
		}
		if err := q.verifyPackedAutoTicket(ctx, auto); err != nil {
			return currentAdmissionTicket{}, false, err
		}
		return currentAdmissionTicket{ticket: auto, kind: packedAdmissionAutoTicketKind}, true, nil
	}
	return currentAdmissionTicket{ticket: legacy, kind: fixedAdmissionTicketKind}, legacy.Version != 0, nil
}

func (q *FixedAdmissionQueue) verifyPackedAutoTicket(ctx context.Context, ticket FixedAdmissionTicket) error {
	runner, runID := ticket.RunnerID, ticket.RunID
	_, fence, found, err := q.readReceiptRow(ctx, runner, fixedAdmissionAutoFenceKind, ticket.Epoch, runID)
	if err != nil {
		return err
	}
	if !found || fence != projectAutoRunnerReserved {
		return errFixedAdmissionCorrupt
	}
	_, held, err := q.readProjectAutoReservation(ctx, runner, runID, ticket.Epoch)
	if err != nil || ticket == held {
		return err
	}
	if ticket.State != FixedAdmissionReleased || !relatedRunTicket(held, ticket, 1) {
		return errFixedAdmissionCorrupt
	}
	proof, found, err := q.readOperation(ctx, runner, ticket.OperationID)
	if err != nil {
		return err
	}
	if !found || proof != (fixedAdmissionEvidence{Ticket: ticket, PreviousOperationID: held.OperationID}) {
		return errFixedAdmissionCorrupt
	}
	return nil
}

const packedFIFOHeadSnapshotLimit = 128

type packedFIFOHeadSnapshot struct {
	head   fixedAdmissionHead
	ticket FixedAdmissionTicket
}

func (q *FixedAdmissionQueue) packedFIFOHeadAtVersion(ctx context.Context, runner string,
	head fixedAdmissionHead,
) (FixedAdmissionTicket, bool, error) {
	q.packedHeadsMu.Lock()
	previous, found := q.packedHeads[runner]
	q.packedHeadsMu.Unlock()
	if found && previous.head == head {
		if err := ctx.Err(); err != nil {
			return FixedAdmissionTicket{}, false, err
		}
		// The caller just read this head at LOCAL_SERIAL. Every change to
		// the packed FIFO and its queued tickets advances that version in
		// the same conditional batch. Reserve still checks the live rows.
		return previous.ticket, true, nil
	}
	ticket, found, err := q.readPackedFIFOHead(ctx, runner)
	if err != nil || !found {
		return ticket, found, err
	}
	q.packedHeadsMu.Lock()
	defer q.packedHeadsMu.Unlock()
	if newest := q.packedHeads[runner]; newest.head.version <= head.version {
		if q.packedHeads == nil {
			q.packedHeads = make(map[string]packedFIFOHeadSnapshot)
		} else if newest.head.version == 0 && len(q.packedHeads) >= packedFIFOHeadSnapshotLimit {
			clear(q.packedHeads)
		}
		// A miss may have read a newer FIFO. Its earlier version will then
		// fail the next serial head check, so the hint cannot skip rereading.
		q.packedHeads[runner] = packedFIFOHeadSnapshot{head: head, ticket: ticket}
	}
	return ticket, true, nil
}

func (q *FixedAdmissionQueue) readPackedFIFOHead(ctx context.Context, runner string) (FixedAdmissionTicket, bool, error) {
	page, err := q.readPackedAdmissionPage(ctx, runner, 0)
	if errors.Is(err, gocql.ErrNotFound) {
		return FixedAdmissionTicket{}, false, nil
	}
	if err != nil {
		return FixedAdmissionTicket{}, false, err
	}
	first := page.Entries[0]
	ticket, start, err := q.readPackedFixedTicket(ctx, runner, first.RunID)
	if errors.Is(err, gocql.ErrNotFound) {
		return FixedAdmissionTicket{}, false, nil
	}
	if err != nil {
		return FixedAdmissionTicket{}, false, err
	}
	if start != page.First || ticket.Sequence != first.Sequence || ticket.State != FixedAdmissionQueued {
		return FixedAdmissionTicket{}, false, nil
	}
	return ticket, true, nil
}
