// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/gocql/gocql"
)

// One head statement and three statements per queued ticket fit in ten
// conditional statements. Every row belongs to the same Runner partition.
const (
	fixedAdmissionEnqueueBatchLimit     = 3
	fixedAdmissionEnqueueStatementLimit = 10
)

type fixedAdmissionEnqueueEntry struct {
	runID string
	op    gocql.UUID
}

type fixedAdmissionEnqueueResult struct {
	ticket FixedAdmissionTicket
	err    error
}

type fixedAdmissionEnqueueFill func([]fixedAdmissionEnqueueEntry, time.Time, time.Duration) ([]fixedAdmissionEnqueueEntry, *fixedAdmissionEnqueueTimings)

// enqueueBatch returns the immutable initial receipt or error for every entry
// in input order. A successful conditional batch makes the new tickets visible
// together, with consecutive FIFO sequence numbers.
func (q *FixedAdmissionQueue) enqueueBatch(ctx context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry) []fixedAdmissionEnqueueResult {
	return q.enqueueBatchWithConfirmedHead(ctx, runnerID, entries, nil, nil)
}

// The lane may offer its last acknowledged head as a proposal. The conditional
// write still checks its version in the Runner partition before publishing.
func (q *FixedAdmissionQueue) enqueueBatchWithConfirmedHead(ctx context.Context, runnerID string,
	entries []fixedAdmissionEnqueueEntry, confirmedHead *fixedAdmissionHead, fill fixedAdmissionEnqueueFill,
) []fixedAdmissionEnqueueResult {
	var proposal fixedAdmissionHead
	if confirmedHead != nil {
		proposal = *confirmedHead
		*confirmedHead = fixedAdmissionHead{}
	}
	timings, _ := ctx.Value(fixedAdmissionEnqueueTimingKey{}).(*fixedAdmissionEnqueueTimings)
	results := make([]fixedAdmissionEnqueueResult, len(entries))
	pending := make([]int, 0, len(entries))
	for i, entry := range entries {
		if len(entries) > fixedAdmissionEnqueueBatchLimit || !validFixedAdmissionScope(runnerID, entry.runID) || entry.op == (gocql.UUID{}) {
			results[i].err = errFixedAdmissionInvalid
			continue
		}
		pending = append(pending, i)
	}
	fail := func(err error) []fixedAdmissionEnqueueResult {
		for _, i := range pending {
			results[i].err = err
		}
		return results
	}
	proposalReady := proposal.version != 0
	for attempts := 0; len(pending) > 0; {
		candidates := distinctFixedAdmissionEnqueues(entries, pending)
		width := int64(len(candidates))
		current := proposal
		if !proposalReady || fixedEnqueueHeadAtLimit(current, width) {
			if attempts == fixedAdmissionCASAttempts {
				break
			}
			attempts++
			started := timings.start()
			if fill != nil && started.IsZero() {
				started = time.Now()
			}
			var err error
			current, err = q.readHead(ctx, runnerID)
			var elapsed time.Duration
			if !started.IsZero() {
				elapsed = time.Since(started)
				if timings != nil {
					timings[fixedEnqueueHeadStage] += elapsed
				}
			}
			if err != nil {
				return fail(err)
			}
			// The initial lane prefix can have arrived before the other
			// commands finish. Use only the time already spent reading the
			// cold head to collect more durable commands in arrival order.
			if fill != nil && attempts == 1 && ctx.Err() == nil && !fixedEnqueueHeadAtLimit(current, fixedAdmissionEnqueueBatchLimit) {
				original := len(entries)
				var filledTimings *fixedAdmissionEnqueueTimings
				entries, filledTimings = fill(entries, started, elapsed)
				if timings == nil && filledTimings != nil {
					timings = filledTimings
					timings[fixedEnqueueHeadStage] += elapsed
				}
				results = append(results, make([]fixedAdmissionEnqueueResult, len(entries)-original)...)
				for i := original; i < len(entries); i++ {
					pending = append(pending, i)
				}
				if len(entries) != original {
					candidates = distinctFixedAdmissionEnqueues(entries, pending)
					width = int64(len(candidates))
				}
			}
			fill = nil
		}
		if fixedEnqueueHeadAtLimit(current, width) {
			started := timings.start()
			_, unresolved, err := q.reconcileFixedEnqueue(ctx, runnerID, entries, pending, results)
			timings.record(fixedEnqueueConflictStage, started)
			pending = unresolved
			if err != nil {
				return fail(err)
			}
			return fail(ErrFixedAdmissionConflict)
		}
		next := current
		next.version += width
		next.sequence += width
		next.queued += width
		batch := q.admissionBatch(ctx)
		if err := q.writeAdmissionHead(batch, runnerID, current, next); err != nil {
			return fail(err)
		}
		proofs := make([]fixedAdmissionEvidence, len(candidates))
		for i, entry := range candidates {
			proofs[i].Ticket = FixedAdmissionTicket{RunnerID: runnerID, RunID: entry.runID, Sequence: current.sequence + int64(i+1),
				Epoch: 1, Version: 1, State: FixedAdmissionQueued, OperationID: entry.op}
			if err := q.writeQueuedAdmission(batch, proofs[i]); err != nil {
				return fail(err)
			}
		}
		if len(batch.Entries) > fixedAdmissionEnqueueStatementLimit {
			return fail(errFixedAdmissionInvalid)
		}
		started := timings.start()
		applied, err := q.executeAdmissionBatchCAS(batch)
		timings.record(fixedEnqueueCASStage, started)
		if applied || err != nil {
			started = timings.start()
			q.finishFixedEnqueueBatch(ctx, entries, pending, results, proofs, err != nil)
			if err != nil {
				timings.record(fixedEnqueueAmbiguousStage, started)
			} else if confirmedHead != nil {
				*confirmedHead = next
			}
			return results
		}
		// A rejected CAS did not publish any candidate. Resolve existing
		// operations and retry only the entries still eligible to enqueue.
		started = timings.start()
		nextHead, unresolved, err := q.reconcileFixedEnqueue(ctx, runnerID, entries, pending, results)
		timings.record(fixedEnqueueConflictStage, started)
		pending = unresolved
		if err != nil {
			return fail(err)
		}
		if attempts == fixedAdmissionCASAttempts {
			break
		}
		attempts++
		proposal, proposalReady = nextHead, true
	}
	return fail(ErrFixedAdmissionConflict)
}

func fixedEnqueueHeadAtLimit(head fixedAdmissionHead, width int64) bool {
	return head.version > math.MaxInt64-width || head.sequence > math.MaxInt64-width ||
		head.queued > int64(math.MaxInt)-width
}

// Distinct candidates avoid writing two conditions for the same ticket or
// operation row. Exact duplicates share the result of their first candidate.
func distinctFixedAdmissionEnqueues(entries []fixedAdmissionEnqueueEntry, pending []int) []fixedAdmissionEnqueueEntry {
	candidates := make([]fixedAdmissionEnqueueEntry, 0, len(pending))
	byRun := make(map[string]bool, len(pending))
	byOp := make(map[gocql.UUID]bool, len(pending))
	for _, i := range pending {
		entry := entries[i]
		if byRun[entry.runID] || byOp[entry.op] {
			continue
		}
		byRun[entry.runID], byOp[entry.op] = true, true
		candidates = append(candidates, entry)
	}
	return candidates
}

type fixedEnqueueRowKey struct {
	kind int
	id   string
}

type fixedEnqueueRow struct {
	head fixedAdmissionHead
	raw  []byte
}

// A rejected batch did not write. Read the counters and the relevant receipts
// in one serial read of this Runner partition. A newer commit after the read
// still has to pass the same conditional batch checks when we retry.
func (q *FixedAdmissionQueue) reconcileFixedEnqueue(ctx context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry,
	pending []int, results []fixedAdmissionEnqueueResult,
) (fixedAdmissionHead, []int, error) {
	headKey := fixedEnqueueRowKey{kind: fixedAdmissionHeadKind}
	keys := map[fixedEnqueueRowKey]bool{headKey: true}
	for _, i := range pending {
		entry := entries[i]
		keys[fixedEnqueueRowKey{kind: fixedAdmissionOperationKind, id: entry.op.String()}] = true
		keys[fixedEnqueueRowKey{kind: fixedAdmissionTicketKind, id: entry.runID}] = true
	}
	args := make([]any, 1, 1+2*len(keys))
	args[0] = runnerID
	for key := range keys {
		args = append(args, key.kind, key.id)
	}
	statement := "SELECT kind,run_id,version,next_seq,occupied,receipt FROM " + q.table +
		" WHERE runner_id=? AND (kind,sequence,run_id) IN (" + strings.Repeat("(?,0,?),", len(keys)-1) + "(?,0,?))"
	iter := q.query(ctx, statement, args...).Consistency(gocql.LocalSerial).Iter()
	rows := make(map[fixedEnqueueRowKey]fixedEnqueueRow, len(keys))
	for {
		var key fixedEnqueueRowKey
		var row fixedEnqueueRow
		if !iter.Scan(&key.kind, &key.id, &row.head.version, &row.head.sequence, &row.head.occupied, &row.raw) {
			break
		}
		if _, duplicate := rows[key]; duplicate || !keys[key] {
			_ = iter.Close()
			return fixedAdmissionHead{}, pending, errFixedAdmissionCorrupt
		}
		rows[key] = row
	}
	if err := iter.Close(); err != nil {
		return fixedAdmissionHead{}, pending, catalogFailure(ctx, "could not reconcile ScyllaDB fixed admission enqueue")
	}

	unresolved := pending[:0]
	for _, i := range pending {
		entry := entries[i]
		if row, ok := rows[fixedEnqueueRowKey{kind: fixedAdmissionOperationKind, id: entry.op.String()}]; ok {
			proof, err := decodeFixedAdmissionOperation(row.raw, runnerID, entry.op, row.head.version)
			ticket, err := checkFixedEnqueueReplay(proof, entry.runID, err)
			results[i] = fixedAdmissionEnqueueResult{ticket: ticket, err: err}
		} else if row, ok := rows[fixedEnqueueRowKey{kind: fixedAdmissionTicketKind, id: entry.runID}]; ok {
			_, err := decodeFixedAdmissionTicket(row.raw, runnerID, entry.runID, row.head.version)
			if err == nil {
				err = ErrFixedAdmissionConflict
			}
			results[i].err = err
		} else {
			unresolved = append(unresolved, i)
		}
	}
	if len(unresolved) > 0 {
		if row, ok := rows[headKey]; ok {
			head, err := decodeFixedAdmissionHead(row.head, row.raw)
			return head, unresolved, err
		}
	}
	return fixedAdmissionHead{}, unresolved, nil
}

func (q *FixedAdmissionQueue) finishFixedEnqueueBatch(ctx context.Context, entries []fixedAdmissionEnqueueEntry, pending []int,
	results []fixedAdmissionEnqueueResult, proofs []fixedAdmissionEvidence, ambiguous bool,
) {
	confirmed := make([]fixedAdmissionEnqueueResult, len(proofs))
	if ambiguous {
		// Each verification uses the same local-serial read and detached
		// deadline as the one-entry path. Never submit an ambiguous write again.
		var group sync.WaitGroup
		for i, proof := range proofs {
			group.Go(func() {
				applied, err := q.confirmAdmissionOperation(ctx, proof)
				ticket, err := admissionResult(proof.Ticket, applied, err)
				confirmed[i] = fixedAdmissionEnqueueResult{ticket: ticket, err: err}
			})
		}
		group.Wait()
	} else {
		for i, proof := range proofs {
			confirmed[i].ticket = proof.Ticket
		}
	}
	for _, i := range pending {
		result := fixedAdmissionEnqueueResult{err: ErrFixedAdmissionCommitUnknown}
		for j, proof := range proofs {
			sameRun := entries[i].runID == proof.Ticket.RunID
			sameOp := entries[i].op == proof.Ticket.OperationID
			if sameRun && sameOp {
				result = confirmed[j]
				break
			}
			if (sameRun || sameOp) && confirmed[j].err == nil {
				result.err = ErrFixedAdmissionConflict
			}
		}
		results[i] = result
	}
}
