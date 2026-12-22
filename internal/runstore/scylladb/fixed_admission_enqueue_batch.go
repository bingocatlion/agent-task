// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"math"
	"sync"

	"github.com/gocql/gocql"
)

// One head statement and three statements per queued ticket fit in ten
// conditional statements. Every row belongs to the same Runner partition.
const fixedAdmissionEnqueueBatchLimit = 3

type fixedAdmissionEnqueueEntry struct {
	runID string
	op    gocql.UUID
}

type fixedAdmissionEnqueueResult struct {
	ticket FixedAdmissionTicket
	err    error
}

// enqueueBatch returns the immutable initial receipt or error for every entry
// in input order. A successful conditional batch makes the new tickets visible
// together, with consecutive FIFO sequence numbers.
func (q *FixedAdmissionQueue) enqueueBatch(ctx context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry) []fixedAdmissionEnqueueResult {
	return q.enqueueBatchWithConfirmedHead(ctx, runnerID, entries, nil)
}

// The lane may offer its last acknowledged head as a proposal. The conditional
// write still checks its version in the Runner partition before publishing.
func (q *FixedAdmissionQueue) enqueueBatchWithConfirmedHead(ctx context.Context, runnerID string,
	entries []fixedAdmissionEnqueueEntry, confirmedHead *fixedAdmissionHead,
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
	for attempts := 0; len(pending) > 0; {
		candidates := distinctFixedAdmissionEnqueues(entries, pending)
		width := int64(len(candidates))
		current := proposal
		proposal = fixedAdmissionHead{}
		if current.version == 0 || fixedEnqueueHeadAtLimit(current, width) {
			if attempts == fixedAdmissionCASAttempts {
				break
			}
			attempts++
			started := timings.start()
			var err error
			current, err = q.readHead(ctx, runnerID)
			timings.record(fixedEnqueueHeadStage, started)
			if err != nil {
				return fail(err)
			}
		}
		if fixedEnqueueHeadAtLimit(current, width) {
			started := timings.start()
			pending = q.resolveFixedEnqueueReplays(ctx, runnerID, entries, pending, results)
			timings.record(fixedEnqueueConflictStage, started)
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
		pending = q.resolveFixedEnqueueReplays(ctx, runnerID, entries, pending, results)
		timings.record(fixedEnqueueConflictStage, started)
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

func (q *FixedAdmissionQueue) resolveFixedEnqueueReplays(ctx context.Context, runnerID string, entries []fixedAdmissionEnqueueEntry,
	pending []int, results []fixedAdmissionEnqueueResult,
) []int {
	var group sync.WaitGroup
	for _, i := range pending {
		group.Go(func() { results[i] = q.findFixedEnqueueReplay(ctx, runnerID, entries[i]) })
	}
	group.Wait()
	unresolved := pending[:0]
	for _, i := range pending {
		if results[i].ticket.RunID == "" && results[i].err == nil {
			unresolved = append(unresolved, i)
		}
	}
	return unresolved
}

func (q *FixedAdmissionQueue) findFixedEnqueueReplay(ctx context.Context, runnerID string, entry fixedAdmissionEnqueueEntry) fixedAdmissionEnqueueResult {
	proof, found, err := q.readOperation(ctx, runnerID, entry.op)
	if err == nil && !found {
		_, found, err = q.ReadTicket(ctx, runnerID, entry.runID)
		if err == nil && !found {
			return fixedAdmissionEnqueueResult{}
		}
		if err == nil {
			// The original operation can commit between our two probes.
			proof, _, err = q.readOperation(ctx, runnerID, entry.op)
		}
	}
	ticket, err := checkFixedEnqueueReplay(proof, entry.runID, err)
	return fixedAdmissionEnqueueResult{ticket: ticket, err: err}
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
