// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"math"
	"time"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const (
	projectAutoRunnerReserved = 1
	projectAutoRunnerFenced   = 2
)

type projectAutoRetirementReceipt struct {
	queued, held, released FixedAdmissionTicket
}

func (proof projectAutoRetirementReceipt) matches(runID string, evidence fixedRunAdmissionEvidence) bool {
	if proof == (projectAutoRetirementReceipt{}) {
		return evidence.Queued == nil && evidence.Held == nil
	}
	return verifyRunTicket(proof.queued, FixedAdmissionQueued) && verifyRunTicket(proof.held, FixedAdmissionHeld) &&
		verifyRunTicket(proof.released, FixedAdmissionReleased) && relatedRunTicket(proof.queued, proof.held, 1) &&
		relatedRunTicket(proof.held, proof.released, 1) && proof.queued.RunID == runID &&
		proof.queued.RunnerID == evidence.RunnerID && proof.queued.Epoch == evidence.Auto.Epoch &&
		(evidence.Queued == nil || *evidence.Queued == proof.queued) && (evidence.Held == nil || *evidence.Held == proof.held)
}

func projectAutoEnqueueOperation(runID string, epoch int64) gocql.UUID {
	return admissionOperation(runID, epoch, "project-auto-enqueue")
}

// projectAutoQueueView resolves the FIFO order and current ticket using the
// active layout. Auto receipts and the epoch fence retain their original keys.
type projectAutoQueueView interface {
	fixedAdmissionHeadStore
	Head(context.Context, string) (FixedAdmissionTicket, bool, error)
	readProjectAutoTicket(context.Context, string, string) (FixedAdmissionTicket, int, bool, error)
	projectAutoTicketKind() int
}

func (q *FixedAdmissionQueue) readProjectAutoTicket(ctx context.Context, runnerID, runID string) (FixedAdmissionTicket, int, bool, error) {
	if q.packedLayout {
		row, found, err := q.readCurrentAdmissionTicket(ctx, runnerID, runID)
		return row.ticket, row.kind, found, err
	}
	ticket, found, err := q.ReadTicket(ctx, runnerID, runID)
	return ticket, fixedAdmissionTicketKind, found, err
}

func (q *FixedAdmissionQueue) projectAutoTicketKind() int { return fixedAdmissionTicketKind }

// reserveProjectAuto writes the same initial/held receipts as a fixed offer in
// one Runner-partition CAS. The queue counters arbitrate against both fixed
// offers and other projects. A fixed head older than the original auto entry
// keeps its precedence, regardless of when this auto placement was selected.
func (c *FixedAdmissionCoordinator) reserveProjectAuto(ctx context.Context, run domain.Run, epoch int64, limit int) (FixedAdmissionTicket, FixedAdmissionTicket, error) {
	return c.reserveProjectAutoWithView(ctx, c.queue, run, epoch, limit)
}

func (c *FixedAdmissionCoordinator) reserveProjectAutoWithView(ctx context.Context, queue projectAutoQueueView,
	run domain.Run, epoch int64, limit int,
) (FixedAdmissionTicket, FixedAdmissionTicket, error) {
	q, runnerID := c.queue, run.ExecutionContext.ExecutionRunnerID
	op := projectAutoEnqueueOperation(run.ID, epoch)
	for range fixedAdmissionCASAttempts {
		_, fence, found, err := q.readReceiptRow(ctx, runnerID, fixedAdmissionAutoFenceKind, epoch, run.ID)
		if err != nil {
			return FixedAdmissionTicket{}, FixedAdmissionTicket{}, err
		}
		if found {
			if fence != projectAutoRunnerReserved {
				return FixedAdmissionTicket{}, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
			}
			return q.readProjectAutoReservation(ctx, runnerID, run.ID, epoch)
		}
		current, err := queue.readHead(ctx, runnerID)
		if err != nil {
			return FixedAdmissionTicket{}, FixedAdmissionTicket{}, err
		}
		if current.version == math.MaxInt64 || current.sequence == math.MaxInt64 {
			return FixedAdmissionTicket{}, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
		}
		if current.occupied == math.MaxInt32 || limit > 0 && current.occupied >= limit {
			return FixedAdmissionTicket{}, FixedAdmissionTicket{}, ErrFixedAdmissionAtCapacity
		}
		if current.queued > 0 {
			fixed, found, err := queue.Head(ctx, runnerID)
			if err != nil {
				return FixedAdmissionTicket{}, FixedAdmissionTicket{}, err
			}
			if !found {
				continue // another scheduler advanced the head
			}
			older, err := c.fixedAdmissionPrecedes(ctx, fixed, run)
			if err != nil {
				return FixedAdmissionTicket{}, FixedAdmissionTicket{}, err
			}
			if older {
				return FixedAdmissionTicket{}, FixedAdmissionTicket{}, ErrFixedAdmissionNotHead
			}
		}
		prior, priorKind, hasPrior, err := queue.readProjectAutoTicket(ctx, runnerID, run.ID)
		if err != nil {
			return FixedAdmissionTicket{}, FixedAdmissionTicket{}, err
		}
		if hasPrior && (prior.Epoch >= epoch || prior.State != FixedAdmissionReleased) {
			return FixedAdmissionTicket{}, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
		}
		next := current
		next.version++
		next.sequence++
		next.occupied++
		queued := FixedAdmissionTicket{RunnerID: runnerID, RunID: run.ID, Sequence: next.sequence, Epoch: epoch,
			Version: 1, State: FixedAdmissionQueued, OperationID: op}
		held := queued
		held.Version, held.State, held.OperationID = 2, FixedAdmissionHeld, admissionOperation(run.ID, epoch, "project-auto-hold")
		batch := q.admissionBatch(ctx)
		if err := queue.writeAdmissionHead(batch, runnerID, current, next); err != nil {
			return FixedAdmissionTicket{}, FixedAdmissionTicket{}, err
		}
		batch.Query("INSERT INTO "+q.table+" (runner_id,kind,sequence,run_id,version) VALUES (?,?,?,?,?) IF NOT EXISTS",
			runnerID, fixedAdmissionAutoFenceKind, epoch, run.ID, projectAutoRunnerReserved)
		write := "INSERT INTO " + q.table + " (runner_id,kind,sequence,run_id,version,receipt) VALUES (?,?,?,?,?,?)"
		for _, evidence := range []fixedAdmissionEvidence{{Ticket: queued}, {Ticket: held, PreviousOperationID: op}} {
			proof, err := json.Marshal(evidence)
			if err != nil {
				return FixedAdmissionTicket{}, FixedAdmissionTicket{}, err
			}
			batch.Query(write+" IF NOT EXISTS", runnerID, fixedAdmissionOperationKind, int64(0), evidence.Ticket.OperationID.String(), evidence.Ticket.Version, proof)
		}
		payload, err := json.Marshal(held)
		if err != nil {
			return FixedAdmissionTicket{}, FixedAdmissionTicket{}, err
		}
		kind := queue.projectAutoTicketKind()
		if current.packed {
			kind = packedAdmissionAutoTicketKind
			if hasPrior && priorKind != packedAdmissionAutoTicketKind && (priorKind != fixedAdmissionTicketKind ||
				prior.OperationID != admissionOperation(run.ID, prior.Epoch, "project-auto-unplace")) {
				return FixedAdmissionTicket{}, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
			}
		}
		if hasPrior && priorKind == kind {
			batch.Query("UPDATE "+q.table+" SET version=?,receipt=? WHERE runner_id=? AND kind=? AND sequence=0 AND run_id=? IF version=?",
				held.Version, payload, runnerID, kind, run.ID, prior.Version)
		} else {
			batch.Query(write+" IF NOT EXISTS", runnerID, kind, int64(0), run.ID, held.Version, payload)
		}
		batch.Query(write, runnerID, fixedAdmissionHeldKind, held.Sequence, run.ID, held.Version, payload)
		batch.Query(write, runnerID, fixedAdmissionPendingKind, held.Sequence, run.ID, held.Version, payload)
		applied, err := q.commitAdmissionBatch(ctx, batch, fixedAdmissionEvidence{Ticket: held, PreviousOperationID: op})
		if err != nil {
			return FixedAdmissionTicket{}, FixedAdmissionTicket{}, err
		}
		if applied {
			return queued, held, nil
		}
	}
	return FixedAdmissionTicket{}, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
}

func (q *FixedAdmissionQueue) readProjectAutoReservation(ctx context.Context, runnerID, runID string, epoch int64) (FixedAdmissionTicket, FixedAdmissionTicket, error) {
	queued, found, err := q.ReadOperation(ctx, runnerID, projectAutoEnqueueOperation(runID, epoch))
	if err != nil {
		return FixedAdmissionTicket{}, FixedAdmissionTicket{}, err
	}
	if !found || queued.RunID != runID || queued.Epoch != epoch || queued.State != FixedAdmissionQueued {
		return FixedAdmissionTicket{}, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
	}
	held, found, err := q.ReadOperation(ctx, runnerID, admissionOperation(runID, epoch, "project-auto-hold"))
	if err != nil {
		return FixedAdmissionTicket{}, FixedAdmissionTicket{}, err
	}
	if !found || held.State != FixedAdmissionHeld || !relatedRunTicket(queued, held, 1) {
		return FixedAdmissionTicket{}, FixedAdmissionTicket{}, ErrFixedAdmissionConflict
	}
	return queued, held, nil
}

// fenceProjectAuto prevents a delayed reservation from taking a slot after
// the run has started retiring. If reservation won first, release that exact
// slot and acknowledge its pending transition before moving the run.
func (q *FixedAdmissionQueue) fenceProjectAuto(ctx context.Context, runnerID, runID string, epoch int64) (projectAutoRetirementReceipt, error) {
	return q.fenceProjectAutoWithView(ctx, q, runnerID, runID, epoch)
}

func (q *FixedAdmissionQueue) fenceProjectAutoWithView(ctx context.Context, queue projectAutoQueueView, runnerID, runID string,
	epoch int64,
) (projectAutoRetirementReceipt, error) {
	stmt := "INSERT INTO " + q.table + " (runner_id,kind,sequence,run_id,version) VALUES (?,?,?,?,?) IF NOT EXISTS"
	applied, err := q.query(ctx, stmt, runnerID, fixedAdmissionAutoFenceKind, epoch, runID, projectAutoRunnerFenced).
		Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).MapScanCAS(make(map[string]any))
	if applied && err == nil {
		return projectAutoRetirementReceipt{}, nil
	}
	if err != nil {
		confirm, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_, fence, found, readErr := q.readReceiptRow(confirm, runnerID, fixedAdmissionAutoFenceKind, epoch, runID)
		if readErr == nil && found && fence == projectAutoRunnerFenced {
			return projectAutoRetirementReceipt{}, nil
		}
		return projectAutoRetirementReceipt{}, ErrFixedAdmissionCommitUnknown
	}
	_, fence, found, err := q.readReceiptRow(ctx, runnerID, fixedAdmissionAutoFenceKind, epoch, runID)
	if err != nil {
		return projectAutoRetirementReceipt{}, err
	}
	if !found || fence != projectAutoRunnerReserved && fence != projectAutoRunnerFenced {
		return projectAutoRetirementReceipt{}, ErrFixedAdmissionConflict
	}
	if fence == projectAutoRunnerFenced {
		return projectAutoRetirementReceipt{}, nil
	}
	queued, held, err := q.readProjectAutoReservation(ctx, runnerID, runID, epoch)
	if err != nil {
		return projectAutoRetirementReceipt{}, err
	}
	released, err := q.changeAdmissionTicketWithHead(ctx, queue, queue.projectAutoTicketKind(), held, FixedAdmissionHeld, FixedAdmissionReleased, 0,
		admissionOperation(runID, epoch, "project-auto-unplace"))
	if err != nil {
		return projectAutoRetirementReceipt{}, err
	}
	if err := q.AckPending(ctx, released); err != nil {
		return projectAutoRetirementReceipt{}, err
	}
	return projectAutoRetirementReceipt{queued: queued, held: held, released: released}, nil
}
