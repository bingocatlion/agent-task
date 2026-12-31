// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/gocql/gocql"
)

// Enqueue allocates a monotonically ordered ticket for this Runner. Only
// the exact enqueue operation can replay a committed initial receipt.
func (q *FixedAdmissionQueue) Enqueue(ctx context.Context, runnerID, runID string, op gocql.UUID) (FixedAdmissionTicket, error) {
	if !validFixedAdmissionScope(runnerID, runID) || op == (gocql.UUID{}) {
		return FixedAdmissionTicket{}, errFixedAdmissionInvalid
	}
	for range fixedAdmissionCASAttempts {
		if result, found, err := q.readOperation(ctx, runnerID, op); err != nil || found {
			return checkFixedEnqueueReplay(result, runID, err)
		}
		if _, found, err := q.ReadTicket(ctx, runnerID, runID); err != nil || found {
			if err != nil {
				return FixedAdmissionTicket{}, err
			}
			// An identical enqueue can have committed between the
			// operation read and this lookup.
			result, _, err := q.readOperation(ctx, runnerID, op)
			return checkFixedEnqueueReplay(result, runID, err)
		}
		current, err := q.readHead(ctx, runnerID)
		if err != nil {
			return FixedAdmissionTicket{}, err
		}
		if current.packed {
			result := q.enqueueBatchWithConfirmedHead(ctx, runnerID, []fixedAdmissionEnqueueEntry{{runID: runID, op: op}}, &current)[0]
			return result.ticket, result.err
		}
		if current.version == math.MaxInt64 || current.sequence == math.MaxInt64 || current.queued == int64(math.MaxInt) {
			return FixedAdmissionTicket{}, ErrFixedAdmissionConflict
		}
		next := current
		next.version++
		next.sequence++
		next.queued++
		ticket := FixedAdmissionTicket{RunnerID: runnerID, RunID: runID, Sequence: next.sequence,
			Epoch: 1, Version: 1, State: FixedAdmissionQueued, OperationID: op}
		evidence := fixedAdmissionEvidence{Ticket: ticket}
		batch := q.admissionBatch(ctx)
		if err := q.writeAdmissionHead(batch, runnerID, current, next); err != nil {
			return FixedAdmissionTicket{}, err
		}
		if err := q.writeQueuedAdmission(batch, evidence); err != nil {
			return FixedAdmissionTicket{}, err
		}
		applied, err := q.commitAdmissionBatch(ctx, batch, evidence)
		if err != nil || applied {
			return admissionResult(ticket, applied, err)
		}
	}
	return FixedAdmissionTicket{}, ErrFixedAdmissionConflict
}

func checkFixedEnqueueReplay(proof fixedAdmissionEvidence, runID string, err error) (FixedAdmissionTicket, error) {
	if err != nil {
		return FixedAdmissionTicket{}, err
	}
	if proof.Ticket.RunID != runID || proof.Ticket.State != FixedAdmissionQueued || proof.Ticket.Version != 1 {
		return FixedAdmissionTicket{}, ErrFixedAdmissionConflict
	}
	return proof.Ticket, nil
}

// Reserve may reserve just the current FIFO head. A zero configured limit
// denotes an unlimited Runner, subject to the stored counter's range.
func (q *FixedAdmissionQueue) Reserve(ctx context.Context, expected FixedAdmissionTicket, limit int, op gocql.UUID) (FixedAdmissionTicket, error) {
	if limit < 0 {
		return FixedAdmissionTicket{}, errFixedAdmissionInvalid
	}
	return q.changeAdmissionTicket(ctx, expected, FixedAdmissionQueued, FixedAdmissionHeld, limit, op)
}

// Reject settles the exact queued ticket without reserving a slot. It can
// also be used for personal cancellation of a non-head queued run.
func (q *FixedAdmissionQueue) Reject(ctx context.Context, expected FixedAdmissionTicket, op gocql.UUID) (FixedAdmissionTicket, error) {
	return q.changeAdmissionTicket(ctx, expected, FixedAdmissionQueued, FixedAdmissionRejected, 0, op)
}

// Release accounts for a held ticket after the coordinator verifies the
// separate run's release authority.
func (q *FixedAdmissionQueue) Release(ctx context.Context, expected FixedAdmissionTicket, op gocql.UUID) (FixedAdmissionTicket, error) {
	return q.changeAdmissionTicket(ctx, expected, FixedAdmissionHeld, FixedAdmissionReleased, 0, op)
}

func (q *FixedAdmissionQueue) changeAdmissionTicket(ctx context.Context, expected FixedAdmissionTicket,
	from, to string, limit int, op gocql.UUID,
) (FixedAdmissionTicket, error) {
	return q.changeAdmissionTicketWithHead(ctx, q, fixedAdmissionTicketKind, expected, from, to, limit, op)
}

type fixedAdmissionHeadStore interface {
	readHead(context.Context, string) (fixedAdmissionHead, error)
	writeAdmissionHead(*gocql.Batch, string, fixedAdmissionHead, fixedAdmissionHead) error
}

func (q *FixedAdmissionQueue) changeAdmissionTicketWithHead(ctx context.Context, head fixedAdmissionHeadStore, kind int,
	expected FixedAdmissionTicket, from, to string, limit int, op gocql.UUID,
) (FixedAdmissionTicket, error) {
	if !validFixedAdmissionTicket(expected) || op == (gocql.UUID{}) || expected.OperationID == op {
		return FixedAdmissionTicket{}, errFixedAdmissionInvalid
	}
	if expected.State != from {
		return FixedAdmissionTicket{}, ErrFixedAdmissionConflict
	}
	ticket := expected
	ticket.Version, ticket.State, ticket.OperationID = expected.Version+1, to, op
	evidence := fixedAdmissionEvidence{Ticket: ticket, PreviousOperationID: expected.OperationID}
	for range fixedAdmissionCASAttempts {
		if proof, found, err := q.readOperation(ctx, ticket.RunnerID, op); err != nil || found {
			return checkFixedTransitionReplay(proof, evidence, err)
		}
		current, err := head.readHead(ctx, ticket.RunnerID)
		if err != nil {
			return FixedAdmissionTicket{}, err
		}
		var actual FixedAdmissionTicket
		var found bool
		physicalKind := kind
		var page int64
		if current.packed {
			var row currentAdmissionTicket
			row, found, err = q.readCurrentAdmissionTicket(ctx, ticket.RunnerID, ticket.RunID)
			actual, physicalKind, page = row.ticket, row.kind, row.pageFirst
		} else {
			actual, found, err = q.readAdmissionTicketAtKind(ctx, ticket.RunnerID, ticket.RunID, kind)
		}
		if err != nil {
			return FixedAdmissionTicket{}, err
		}
		if !found || actual != expected {
			proof, _, err := q.readOperation(ctx, ticket.RunnerID, op)
			return checkFixedTransitionReplay(proof, evidence, err)
		}
		if current.packed && physicalKind == fixedAdmissionOperationKind {
			// The batch still checks the observed head and ticket versions.
			// A concurrent append or transition forces the existing retry.
			batch, updated, err := q.planPackedAdmissionTransition(ctx, current, actual, page, to, op, limit)
			if err != nil {
				proof, found, readErr := q.readOperation(ctx, ticket.RunnerID, op)
				if found || readErr != nil {
					return checkFixedTransitionReplay(proof, evidence, readErr)
				}
				return FixedAdmissionTicket{}, err
			}
			applied, err := q.commitAdmissionBatch(ctx, batch, evidence)
			if err != nil || applied {
				return admissionResult(updated, applied, err)
			}
			continue
		}
		if current.packed && physicalKind != packedAdmissionAutoTicketKind {
			return FixedAdmissionTicket{}, errFixedAdmissionCorrupt
		}
		next := current
		if current.version == math.MaxInt64 || current.version == 0 || current.sequence < ticket.Sequence {
			return FixedAdmissionTicket{}, errFixedAdmissionCorrupt
		}
		next.version++
		if err := q.applyCounterTransition(ctx, current, &next, expected, to, limit); err != nil {
			// Concurrent exact repeats may finish after our initial read,
			// including while we inspect the head's FIFO row.
			proof, found, readErr := q.readOperation(ctx, ticket.RunnerID, op)
			if found || readErr != nil {
				return checkFixedTransitionReplay(proof, evidence, readErr)
			}
			return FixedAdmissionTicket{}, err
		}
		batch := q.admissionBatch(ctx)
		if err := head.writeAdmissionHead(batch, ticket.RunnerID, current, next); err != nil {
			return FixedAdmissionTicket{}, err
		}
		if expected.State == FixedAdmissionQueued {
			batch.Query("DELETE FROM "+q.table+" WHERE runner_id=? AND kind=? AND sequence=? AND run_id=? IF version=?",
				ticket.RunnerID, fixedAdmissionFIFO, ticket.Sequence, ticket.RunID, expected.Version)
		}
		if err := q.writeAdmissionTicketAtKind(batch, evidence, true, physicalKind); err != nil {
			return FixedAdmissionTicket{}, err
		}
		applied, err := q.commitAdmissionBatch(ctx, batch, evidence)
		if err != nil || applied {
			return admissionResult(ticket, applied, err)
		}
	}
	return FixedAdmissionTicket{}, ErrFixedAdmissionConflict
}

func checkFixedTransitionReplay(proof, expected fixedAdmissionEvidence, err error) (FixedAdmissionTicket, error) {
	if err != nil {
		return FixedAdmissionTicket{}, err
	}
	if proof != expected {
		return FixedAdmissionTicket{}, ErrFixedAdmissionConflict
	}
	return proof.Ticket, nil
}

func (q *FixedAdmissionQueue) applyCounterTransition(ctx context.Context, current fixedAdmissionHead, next *fixedAdmissionHead,
	ticket FixedAdmissionTicket, to string, limit int,
) error {
	switch to {
	case FixedAdmissionHeld:
		head, found, err := q.readFIFOHead(ctx, ticket.RunnerID)
		if err != nil {
			return err
		}
		if !found || !head.matches(ticket) {
			return ErrFixedAdmissionNotHead
		}
		if current.occupied == math.MaxInt32 || limit > 0 && current.occupied >= limit {
			return ErrFixedAdmissionAtCapacity
		}
		if current.queued <= 0 {
			return errFixedAdmissionCorrupt
		}
		next.occupied++
		next.queued--
	case FixedAdmissionRejected:
		if current.queued <= 0 {
			return errFixedAdmissionCorrupt
		}
		next.queued--
	case FixedAdmissionReleased:
		if current.occupied <= 0 {
			return errFixedAdmissionCorrupt
		}
		next.occupied--
	default:
		return errFixedAdmissionInvalid
	}
	return nil
}

func admissionResult(ticket FixedAdmissionTicket, applied bool, err error) (FixedAdmissionTicket, error) {
	if !applied || err != nil {
		return FixedAdmissionTicket{}, err
	}
	return ticket, nil
}

func (q *FixedAdmissionQueue) admissionBatch(ctx context.Context) *gocql.Batch {
	batch := q.session.BatchWithContext(ctx, gocql.LoggedBatch).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
	batch.SetConsistency(gocql.LocalQuorum)
	return batch
}

func (q *FixedAdmissionQueue) writeAdmissionHead(batch *gocql.Batch, runnerID string, current, next fixedAdmissionHead) error {
	var state any = fixedAdmissionHeadPayload{Queued: next.queued}
	if next.packed {
		if !q.packedLayout {
			return errFixedAdmissionCorrupt
		}
		state = packedAdmissionHeadPayload{Queued: -1, Format: 2, QueuedOperations: next.queued}
	}
	payload, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if current.version == 0 {
		batch.Query("INSERT INTO "+q.table+" (runner_id,kind,sequence,run_id,version,next_seq,occupied,receipt) "+
			"VALUES (?,?,0,'',?,?,?,?) IF NOT EXISTS", runnerID, fixedAdmissionHeadKind, next.version, next.sequence, next.occupied, payload)
	} else {
		batch.Query("UPDATE "+q.table+" SET version=?,next_seq=?,occupied=?,receipt=? WHERE runner_id=? AND kind=? "+
			"AND sequence=0 AND run_id='' IF version=?", next.version, next.sequence, next.occupied, payload, runnerID,
			fixedAdmissionHeadKind, current.version)
	}
	return nil
}

func (q *FixedAdmissionQueue) writeAdmissionTicket(batch *gocql.Batch, evidence fixedAdmissionEvidence, transition bool) error {
	return q.writeAdmissionTicketAtKind(batch, evidence, transition, fixedAdmissionTicketKind)
}

func (q *FixedAdmissionQueue) writeAdmissionTicketAtKind(batch *gocql.Batch, evidence fixedAdmissionEvidence, transition bool, kind int) error {
	ticket := evidence.Ticket
	proof, err := json.Marshal(evidence)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(ticket)
	if err != nil {
		return err
	}
	write := "INSERT INTO " + q.table + " (runner_id,kind,sequence,run_id,version,receipt) VALUES (?,?,?,?,?,?)"
	if transition {
		batch.Query("UPDATE "+q.table+" SET version=?,receipt=? WHERE runner_id=? AND kind=? AND sequence=0 AND run_id=? "+
			"IF version=?", ticket.Version, payload, ticket.RunnerID, kind, ticket.RunID, ticket.Version-1)
		batch.Query(write, ticket.RunnerID, fixedAdmissionPendingKind, ticket.Sequence, ticket.RunID, ticket.Version, payload)
		if q.heldIndex {
			switch ticket.State {
			case FixedAdmissionHeld:
				batch.Query(write, ticket.RunnerID, fixedAdmissionHeldKind, ticket.Sequence, ticket.RunID, ticket.Version, payload)
			case FixedAdmissionReleased:
				batch.Query("DELETE FROM "+q.table+" WHERE runner_id=? AND kind=? AND sequence=? AND run_id=?",
					ticket.RunnerID, fixedAdmissionHeldKind, ticket.Sequence, ticket.RunID)
			}
		}
	} else {
		batch.Query(write+" IF NOT EXISTS", ticket.RunnerID, kind, int64(0), ticket.RunID, ticket.Version, payload)
	}
	batch.Query(write+" IF NOT EXISTS", ticket.RunnerID, fixedAdmissionOperationKind, int64(0), ticket.OperationID.String(), ticket.Version, proof)
	return nil
}

func (q *FixedAdmissionQueue) writeQueuedAdmission(batch *gocql.Batch, evidence fixedAdmissionEvidence) error {
	ticket := evidence.Ticket
	batch.Query("INSERT INTO "+q.table+" (runner_id,kind,sequence,run_id,version) VALUES (?,?,?,?,?) IF NOT EXISTS",
		ticket.RunnerID, fixedAdmissionFIFO, ticket.Sequence, ticket.RunID, ticket.Version)
	return q.writeAdmissionTicket(batch, evidence, false)
}

func (q *FixedAdmissionQueue) commitAdmissionBatch(ctx context.Context, batch *gocql.Batch, evidence fixedAdmissionEvidence) (bool, error) {
	applied, err := q.executeAdmissionBatchCAS(batch)
	if err == nil {
		return applied, nil
	}
	return q.confirmAdmissionOperation(ctx, evidence)
}

func (q *FixedAdmissionQueue) executeAdmissionBatchCAS(batch *gocql.Batch) (bool, error) {
	applied, rows, err := q.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if rows != nil {
		err = errors.Join(err, rows.Close())
	}
	return applied, err
}

func (q *FixedAdmissionQueue) confirmAdmissionOperation(ctx context.Context, evidence fixedAdmissionEvidence) (bool, error) {
	// Recover only this exact operation. Its proof is immutable even if
	// another process has already advanced the ticket or acknowledged it.
	verify, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	read, found, readErr := q.readOperation(verify, evidence.Ticket.RunnerID, evidence.Ticket.OperationID)
	if readErr == nil && found {
		if read == evidence {
			return true, nil
		}
		return false, ErrFixedAdmissionConflict
	}
	return false, ErrFixedAdmissionCommitUnknown
}

// AckPending removes just the run transition that the coordinator observed
// in the run partition. A newer pending state cannot be acknowledged by an
// older ticket.
func (q *FixedAdmissionQueue) AckPending(ctx context.Context, ticket FixedAdmissionTicket) error {
	if !validFixedAdmissionTicket(ticket) || ticket.State == FixedAdmissionQueued {
		return errFixedAdmissionInvalid
	}
	payload, err := json.Marshal(ticket)
	if err != nil {
		return err
	}
	query := "DELETE FROM " + q.table + " WHERE runner_id=? AND kind=? AND sequence=? AND run_id=? IF version=? AND receipt=?"
	applied, err := q.query(ctx, query, ticket.RunnerID, fixedAdmissionPendingKind, ticket.Sequence, ticket.RunID, ticket.Version, payload).
		Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).MapScanCAS(make(map[string]any))
	if err == nil && applied {
		return nil
	}
	verify, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	raw, version, found, readErr := q.readReceiptRow(verify, ticket.RunnerID, fixedAdmissionPendingKind, ticket.Sequence, ticket.RunID)
	if readErr == nil {
		if !found {
			return nil
		}
		current, readErr := decodeFixedAdmissionTicket(raw, ticket.RunnerID, ticket.RunID, version)
		if readErr != nil || current.Sequence != ticket.Sequence || current.Epoch != ticket.Epoch {
			return errFixedAdmissionCorrupt
		}
		if version > ticket.Version {
			return nil
		}
		if err == nil {
			return ErrFixedAdmissionConflict
		}
	}
	return ErrFixedAdmissionCommitUnknown
}
