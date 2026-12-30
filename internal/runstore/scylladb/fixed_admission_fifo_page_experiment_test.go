// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/gocql/gocql"
)

// This experiment uses separate fixture tables. No production reader, writer
// or schema knows about page rows or the bounded eight-ticket proof model.
const (
	fifoExperimentPageKind   = 20
	fifoExperimentPageSpan   = 8
	fifoExperimentStatements = 10
	fifoExperimentProofLimit = 32
)

type fifoExperimentLocator struct {
	Sequence int64
	RunID    string
}

type fifoExperimentPayload struct {
	Queued     int64
	Tail       []fifoExperimentLocator
	Operations map[string]fixedAdmissionEvidence
}

type fifoExperimentHead struct {
	fixedAdmissionHead
	fifoExperimentPayload
}

type fifoExperimentQueue struct {
	*FixedAdmissionQueue
	width int
}

func (q fifoExperimentQueue) head(ctx context.Context, runner string) (fifoExperimentHead, error) {
	var head fifoExperimentHead
	var raw []byte
	stmt := "SELECT version,next_seq,occupied,receipt FROM " + q.table + " WHERE runner_id=? AND kind=? AND sequence=0 AND run_id=''"
	err := q.query(ctx, stmt, runner, fixedAdmissionHeadKind).Consistency(gocql.LocalSerial).
		Scan(&head.version, &head.sequence, &head.occupied, &raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return head, nil
	}
	if err != nil {
		return head, err
	}
	err = json.Unmarshal(raw, &head.fifoExperimentPayload)
	head.queued = head.Queued
	if err == nil && (head.version <= 0 || head.queued < 0 || len(head.Tail) > fifoExperimentPageSpan) {
		err = errFixedAdmissionCorrupt
	}
	return head, err
}

func (q fifoExperimentQueue) writeHead(batch *gocql.Batch, runner string, current, next fifoExperimentHead) error {
	payload, err := json.Marshal(next.fifoExperimentPayload)
	if err != nil {
		return err
	}
	if current.version == 0 {
		batch.Query("INSERT INTO "+q.table+" (runner_id,kind,sequence,run_id,version,next_seq,occupied,receipt) "+
			"VALUES (?,?,0,'',?,?,?,?) IF NOT EXISTS", runner, fixedAdmissionHeadKind, next.version, next.sequence, next.occupied, payload)
	} else {
		batch.Query("UPDATE "+q.table+" SET version=?,next_seq=?,occupied=?,receipt=? WHERE runner_id=? AND kind=? "+
			"AND sequence=0 AND run_id='' IF version=?", next.version, next.sequence, next.occupied, payload,
			runner, fixedAdmissionHeadKind, current.version)
	}
	return nil
}

func fifoExperimentPage(sequence int64) int64 { return (sequence - 1) / fifoExperimentPageSpan }

func (q fifoExperimentQueue) append(ctx context.Context, runner string, current fifoExperimentHead,
	entries []fixedAdmissionEnqueueEntry,
) (*gocql.Batch, fifoExperimentHead, []FixedAdmissionTicket, error) {
	if len(entries) == 0 || len(entries) > q.width || fixedEnqueueHeadAtLimit(current.fixedAdmissionHead, int64(len(entries))) {
		return nil, current, nil, errFixedAdmissionInvalid
	}
	if q.width == 8 && len(current.Operations)+len(entries) > fifoExperimentProofLimit {
		// The shared-row model deliberately fails at its proof budget. It
		// must neither evict old receipts nor silently publish without them.
		return nil, current, nil, errFixedAdmissionInvalid
	}
	batch := q.admissionBatch(ctx)
	next := current
	next.Tail = slices.Clone(current.Tail)
	next.version += int64(len(entries))
	next.Queued += int64(len(entries))
	next.queued = next.Queued
	if q.width == 8 {
		next.Operations = maps.Clone(current.Operations)
		if next.Operations == nil {
			next.Operations = make(map[string]fixedAdmissionEvidence)
		}
	}
	byRun := make(map[string]bool, len(entries))
	byOp := make(map[gocql.UUID]bool, len(entries))
	tickets := make([]FixedAdmissionTicket, 0, len(entries))
	for _, entry := range entries {
		_, exists := next.Operations[entry.op.String()]
		if !validFixedAdmissionScope(runner, entry.runID) || entry.op == (gocql.UUID{}) || byRun[entry.runID] || byOp[entry.op] || exists {
			return nil, current, nil, ErrFixedAdmissionConflict
		}
		byRun[entry.runID], byOp[entry.op] = true, true
		previous := next.sequence
		next.sequence++
		if previous > 0 && fifoExperimentPage(previous) != fifoExperimentPage(next.sequence) {
			if len(next.Tail) > 0 {
				raw, err := json.Marshal(next.Tail)
				if err != nil {
					return nil, current, nil, err
				}
				batch.Query("INSERT INTO "+q.table+" (runner_id,kind,sequence,run_id,version,receipt) VALUES (?,?,?,'',?,?) IF NOT EXISTS",
					runner, fifoExperimentPageKind, fifoExperimentPage(previous), next.version, raw)
			}
			next.Tail = nil
		}
		ticket := FixedAdmissionTicket{RunnerID: runner, RunID: entry.runID, Sequence: next.sequence,
			Epoch: 1, Version: 1, State: FixedAdmissionQueued, OperationID: entry.op}
		if q.width == 8 {
			raw, err := json.Marshal(ticket)
			if err != nil {
				return nil, current, nil, err
			}
			batch.Query("INSERT INTO "+q.table+" (runner_id,kind,sequence,run_id,version,receipt) VALUES (?,?,0,?,?,?) IF NOT EXISTS",
				runner, fixedAdmissionTicketKind, ticket.RunID, ticket.Version, raw)
			next.Operations[entry.op.String()] = fixedAdmissionEvidence{Ticket: ticket}
		} else if err := q.writeAdmissionTicket(batch, fixedAdmissionEvidence{Ticket: ticket}, false); err != nil {
			return nil, current, nil, err
		}
		next.Tail = append(next.Tail, fifoExperimentLocator{Sequence: ticket.Sequence, RunID: ticket.RunID})
		tickets = append(tickets, ticket)
	}
	if err := q.writeHead(batch, runner, current, next); err != nil {
		return nil, current, nil, err
	}
	return batch, next, tickets, nil
}

func (q fifoExperimentQueue) execute(t *testing.T, batch *gocql.Batch, applied bool) {
	t.Helper()
	if len(batch.Entries) > fifoExperimentStatements {
		t.Fatalf("FIFO experiment built %d conditional statements", len(batch.Entries))
	}
	if ok, err := q.executeAdmissionBatchCAS(batch); err != nil || ok != applied {
		t.Fatalf("conditional FIFO batch: applied=%t want=%t err=%v", ok, applied, err)
	}
}

func (q fifoExperimentQueue) initial(ctx context.Context, runner string, entry fixedAdmissionEnqueueEntry) (FixedAdmissionTicket, error) {
	var ticket FixedAdmissionTicket
	var found bool
	var err error
	if q.width == 8 {
		var head fifoExperimentHead
		head, err = q.head(ctx, runner)
		proof, exists := head.Operations[entry.op.String()]
		ticket, found = proof.Ticket, exists
	} else {
		ticket, found, err = q.ReadOperation(ctx, runner, entry.op)
	}
	if err != nil || !found {
		return FixedAdmissionTicket{}, errors.Join(ErrFixedAdmissionCommitUnknown, err)
	}
	return checkFixedEnqueueReplay(fixedAdmissionEvidence{Ticket: ticket}, entry.runID, nil)
}

func (q fifoExperimentQueue) first(ctx context.Context, runner string, head fifoExperimentHead) (fifoExperimentLocator, error) {
	var raw []byte
	stmt := "SELECT receipt FROM " + q.table + " WHERE runner_id=? AND kind=? LIMIT 1"
	err := q.query(ctx, stmt, runner, fifoExperimentPageKind).Consistency(gocql.LocalSerial).Scan(&raw)
	var locators []fifoExperimentLocator
	if errors.Is(err, gocql.ErrNotFound) {
		locators = head.Tail
	} else if err == nil {
		err = json.Unmarshal(raw, &locators)
	}
	if err != nil && !errors.Is(err, gocql.ErrNotFound) {
		return fifoExperimentLocator{}, err
	}
	if len(locators) == 0 {
		return fifoExperimentLocator{}, errFixedAdmissionCorrupt
	}
	return locators[0], nil
}

func (q fifoExperimentQueue) transition(t *testing.T, ctx context.Context, ticket FixedAdmissionTicket, to string) FixedAdmissionTicket {
	t.Helper()
	runner := ticket.RunnerID
	current, err := q.head(ctx, runner)
	if err != nil {
		t.Fatal(err)
	}
	if stored, found, err := q.ReadTicket(ctx, runner, ticket.RunID); err != nil || !found || stored != ticket {
		t.Fatalf("peer could not read exact queued ticket: found=%t err=%v", found, err)
	}
	if to == FixedAdmissionHeld {
		first, err := q.first(ctx, runner, current)
		if err != nil || first.RunID != ticket.RunID || first.Sequence != ticket.Sequence {
			t.Fatalf("peer could not reserve exactly the first ticket: %v", err)
		}
	}
	page := fifoExperimentPage(ticket.Sequence)
	inTail := page == fifoExperimentPage(current.sequence)
	locators := slices.Clone(current.Tail)
	var pageVersion int64
	if !inTail {
		raw, version, found, err := q.readReceiptRow(ctx, runner, fifoExperimentPageKind, page, "")
		if err != nil || !found {
			t.Fatalf("peer could not locate sealed FIFO page: found=%t err=%v", found, err)
		}
		if err := json.Unmarshal(raw, &locators); err != nil {
			t.Fatal(err)
		}
		pageVersion = version
	}
	position := slices.Index(locators, fifoExperimentLocator{Sequence: ticket.Sequence, RunID: ticket.RunID})
	if position < 0 {
		t.Fatal("exact ticket is missing from its queue page")
	}
	locators = slices.Delete(locators, position, position+1)
	next := current
	next.version++
	next.Queued--
	next.queued--
	if to == FixedAdmissionHeld {
		next.occupied++
	}
	batch := q.admissionBatch(ctx)
	switch {
	case inTail:
		next.Tail = locators
	case len(locators) == 0:
		batch.Query("DELETE FROM "+q.table+" WHERE runner_id=? AND kind=? AND sequence=? AND run_id='' IF version=?",
			runner, fifoExperimentPageKind, page, pageVersion)
	default:
		raw, err := json.Marshal(locators)
		if err != nil {
			t.Fatal(err)
		}
		batch.Query("UPDATE "+q.table+" SET version=?,receipt=? WHERE runner_id=? AND kind=? AND sequence=? AND run_id='' IF version=?",
			next.version, raw, runner, fifoExperimentPageKind, page, pageVersion)
	}
	advanced := ticket
	advanced.State, advanced.Version, advanced.OperationID = to, ticket.Version+1, fixedAdmissionTestOperation(t)
	proof := fixedAdmissionEvidence{Ticket: advanced, PreviousOperationID: ticket.OperationID}
	if q.width == 8 {
		next.Operations = maps.Clone(current.Operations)
		if _, found := next.Operations[advanced.OperationID.String()]; found || len(next.Operations) == fifoExperimentProofLimit {
			t.Fatal("shared-row model cannot add the exact transition proof")
		}
		next.Operations[advanced.OperationID.String()] = proof
	}
	if err := q.writeHead(batch, runner, current, next); err != nil {
		t.Fatal(err)
	}
	if err := q.writeAdmissionTicket(batch, proof, true); err != nil {
		t.Fatal(err)
	}
	q.execute(t, batch, true)
	return advanced
}

func TestScyllaExecutionFixedAdmissionFIFOPageExperimentRF3(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalogWithReplication(t, 3)
	cfg := testScyllaConnection(t, keyspace)
	var peers int
	rows := session.QueryWithContext(ctx, "SELECT data_center FROM system.peers").Consistency(gocql.One).Iter()
	var peerDC string
	for rows.Scan(&peerDC) {
		if peerDC == cfg.DataCenter {
			peers++
		}
	}
	if err := rows.Close(); err != nil || peers != 2 {
		t.Fatalf("component test requires a three-member ScyllaDB DC: peers=%d err=%v", peers, err)
	}
	peer, err := OpenConnection(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	table := func(t *testing.T, name string) string {
		t.Helper()
		name = qualifiedTable(keyspace, name)
		ddl := "CREATE TABLE " + name + " (runner_id text,kind int,sequence bigint,run_id text,version bigint,next_seq bigint," +
			"occupied int,receipt blob,PRIMARY KEY ((runner_id),kind,sequence,run_id))"
		if err := session.QueryWithContext(ctx, ddl).Exec(); err != nil {
			t.Fatal(err)
		}
		if err := session.AwaitSchemaAgreement(ctx); err != nil {
			t.Fatal(err)
		}
		return name
	}
	entriesFor := func(t *testing.T, prefix string, count int) []fixedAdmissionEnqueueEntry {
		t.Helper()
		out := make([]fixedAdmissionEnqueueEntry, count)
		for i := range out {
			out[i] = testFixedAdmissionEnqueueEntry(t, fmt.Sprintf("%s-%d", prefix, i))
		}
		return out
	}
	const runner = "fifo-page-fixture-runner"
	for _, width := range []int{4, 8} {
		t.Run(fmt.Sprintf("width-%d-recovery", width), func(t *testing.T) {
			store := table(t, fmt.Sprintf("fifo_recovery_%d", width))
			writer := fifoExperimentQueue{FixedAdmissionQueue: &FixedAdmissionQueue{session: session, table: store}, width: width}
			reader := fifoExperimentQueue{FixedAdmissionQueue: &FixedAdmissionQueue{session: peer, table: store}, width: width}
			entries := entriesFor(t, "recovery", fifoExperimentPageSpan+2*width)
			var head fifoExperimentHead
			var queued []FixedAdmissionTicket
			for i := 0; i < fifoExperimentPageSpan; i += width {
				batch, next, tickets, err := writer.append(ctx, runner, head, entries[i:i+width])
				if err != nil {
					t.Fatal(err)
				}
				writer.execute(t, batch, true)
				head = next
				queued = append(queued, tickets...)
			}
			rollover := entries[fifoExperimentPageSpan : fifoExperimentPageSpan+width]
			batch, _, committed, err := writer.append(ctx, runner, head, rollover)
			if err != nil {
				t.Fatal(err)
			}
			if len(batch.Entries) != fifoExperimentStatements {
				t.Fatalf("rollover used %d CQL statements, want exactly 10", len(batch.Entries))
			}
			// Discard the response and retained head after the real commit.
			// The peer recovers the outcome solely from durable exact proofs.
			writer.execute(t, batch, true)
			after, err := reader.head(ctx, runner)
			if err != nil || after.sequence != int64(fifoExperimentPageSpan+width) {
				t.Fatalf("peer could not recover rollover: seq=%d err=%v", after.sequence, err)
			}
			for i, entry := range rollover {
				if proof, err := reader.initial(ctx, runner, entry); err != nil || proof != committed[i] {
					t.Fatalf("lost acknowledgment changed exact operation %d: %v", i, err)
				}
				if ticket, found, err := reader.ReadTicket(ctx, runner, entry.runID); err != nil || !found || ticket != committed[i] {
					t.Fatalf("lost acknowledgment lost ticket %d: found=%t err=%v", i, found, err)
				}
			}
			if _, err := reader.initial(ctx, runner, fixedAdmissionEnqueueEntry{runID: rollover[1].runID, op: rollover[0].op}); !errors.Is(err, ErrFixedAdmissionConflict) {
				t.Fatalf("another run reused the exact operation: %v", err)
			}
			newEntries := entries[fifoExperimentPageSpan+width:]
			stale, _, _, err := writer.append(ctx, runner, after, newEntries)
			if err != nil {
				t.Fatal(err)
			}
			rejected := reader.transition(t, ctx, queued[1], FixedAdmissionRejected)
			held := reader.transition(t, ctx, queued[0], FixedAdmissionHeld)
			writer.execute(t, stale, false)
			if _, found, err := reader.ReadTicket(ctx, runner, newEntries[0].runID); err != nil || found {
				t.Fatalf("rejected stale batch left a ticket: found=%t err=%v", found, err)
			}
			for _, ticket := range []FixedAdmissionTicket{rejected, held} {
				latest, found, err := writer.ReadOperation(ctx, runner, ticket.OperationID)
				if err != nil || !found || latest != ticket {
					t.Fatalf("peer transition lost its independent proof: found=%t err=%v", found, err)
				}
				original := queued[ticket.Sequence-1]
				got, err := writer.initial(ctx, runner, fixedAdmissionEnqueueEntry{runID: original.RunID, op: original.OperationID})
				if err != nil || got != original {
					t.Fatalf("peer transition changed initial replay: %v", err)
				}
			}
			after, err = reader.head(ctx, runner)
			if err != nil || after.queued != int64(fifoExperimentPageSpan+width-2) || after.occupied != 1 {
				t.Fatalf("unexpected counters after peer operations: %+v err=%v", after.fixedAdmissionHead, err)
			}
			first, err := reader.first(ctx, runner, after)
			if err != nil || first.Sequence != 3 || first.RunID != queued[2].RunID {
				t.Fatalf("peer cancellation or reservation changed FIFO order: next sequence=%d err=%v", first.Sequence, err)
			}
			fresh, next, tickets, err := reader.append(ctx, runner, after, newEntries)
			if err != nil {
				t.Fatal(err)
			}
			reader.execute(t, fresh, true)
			if tickets[0].Sequence != after.sequence+1 || next.queued != after.queued+int64(width) {
				t.Fatal("fresh batch did not resume from the exact head after the peer transitions")
			}
		})
	}
	t.Run("measured-turns", func(t *testing.T) {
		const count = 24
		entries := entriesFor(t, "turns", count)
		// Separate tables keep the same Runner partition key and exact input
		// while avoiding a reset of evidence between arms. This is a component
		// probe with a ready backlog, not a dispatch service benchmark.
		for arm, width := range []int{3, 4, 8, 4, 3} {
			store := table(t, fmt.Sprintf("fifo_measure_%d", arm))
			writer := &FixedAdmissionQueue{session: session, table: store}
			paged := fifoExperimentQueue{FixedAdmissionQueue: writer, width: width}
			var legacyHead fixedAdmissionHead
			var pageHead fifoExperimentHead
			var samples []time.Duration
			var maximumStatements int
			for i := 0; i < count; i += width {
				group := entries[i : i+width]
				started := time.Now()
				if width == 3 {
					results := writer.enqueueBatchWithConfirmedHead(ctx, runner, group, &legacyHead)
					samples = append(samples, time.Since(started))
					tickets := assertFixedEnqueueBatchTickets(t, runner, group, results)
					if tickets[len(tickets)-1].Sequence != int64(i+width) {
						t.Fatal("legacy turn lost FIFO sequence")
					}
					maximumStatements = 1 + 3*width
				} else {
					if i == 0 {
						var err error
						pageHead, err = paged.head(ctx, runner)
						if err != nil {
							t.Fatal(err)
						}
					}
					batch, next, tickets, err := paged.append(ctx, runner, pageHead, group)
					if err != nil {
						t.Fatal(err)
					}
					paged.execute(t, batch, true)
					samples = append(samples, time.Since(started))
					if tickets[len(tickets)-1].Sequence != int64(i+width) {
						t.Fatal("paged turn lost FIFO sequence")
					}
					maximumStatements = max(maximumStatements, len(batch.Entries))
					pageHead = next
				}
			}
			var total time.Duration
			for _, sample := range samples {
				total += sample
			}
			ordered := slices.Clone(samples)
			slices.Sort(ordered)
			t.Logf("rf3 fifo experiment arm=%d width=%d admissions=%d turns=%d max_statements=%d total=%v median_turn=%v max_turn=%v turn_times=%v",
				arm+1, width, count, len(samples), maximumStatements, total, ordered[(len(samples)-1)/2], ordered[len(samples)-1], samples)
			if width == 8 {
				overflowEntries := entriesFor(t, "overflow", width)
				batch, next, _, err := paged.append(ctx, runner, pageHead, overflowEntries)
				if err != nil {
					t.Fatal(err)
				}
				paged.execute(t, batch, true)
				if _, _, _, err := paged.append(ctx, runner, next, entriesFor(t, "limit", 1)); !errors.Is(err, errFixedAdmissionInvalid) {
					t.Fatalf("bounded shared row did not refuse to discard permanent proofs: %v", err)
				}
				proof, err := paged.initial(ctx, runner, entries[0])
				if err != nil || proof.Sequence != 1 {
					t.Fatalf("bounded shared row lost its earliest proof: %v", err)
				}
			}
		}
	})
}
