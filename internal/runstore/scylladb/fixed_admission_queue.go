// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"sync"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const (
	fixedAdmissionQueueTable    = "mantis_execution_fixed_admission"
	fixedAdmissionHeadKind      = 0
	fixedAdmissionFIFO          = 1
	fixedAdmissionTicketKind    = 2
	fixedAdmissionOperationKind = 3
	fixedAdmissionPendingKind   = 4
	fixedAdmissionHeldKind      = 5
	fixedAdmissionAutoFenceKind = 6
	fixedAdmissionCASAttempts   = 12
	fixedAdmissionPendingLimit  = 128

	FixedAdmissionQueued   = "queued"
	FixedAdmissionHeld     = "held"
	FixedAdmissionRejected = "rejected"
	FixedAdmissionReleased = "released"
)

var (
	ErrFixedAdmissionConflict      = errors.New("ScyllaDB fixed admission ticket or operation changed")
	ErrFixedAdmissionNotHead       = errors.New("ScyllaDB fixed admission ticket is not the Runner's queue head")
	ErrFixedAdmissionAtCapacity    = errors.New("ScyllaDB fixed admission Runner has no free slot")
	ErrFixedAdmissionCommitUnknown = errors.New("ScyllaDB fixed admission operation could not be confirmed")
	errFixedAdmissionInvalid       = errors.New("invalid ScyllaDB fixed admission request")
	errFixedAdmissionCorrupt       = errors.New("inconsistent ScyllaDB fixed admission authority")
)

// FixedAdmissionQueue owns FIFO order and occupied slots for each fixed
// Runner. Authentication and the separate run command are the coordinator's
// responsibility.
type FixedAdmissionQueue struct {
	session       *gocql.Session
	table         string
	heldIndex     bool
	packedLayout  bool
	packedHeadsMu sync.Mutex
	packedHeads   map[string]packedFIFOHeadSnapshot
}

// FixedAdmissionTicket identifies one permanently scoped offer. Sequence is
// assigned under its Runner's Paxos order. Version and OperationID distinguish
// the individual transitions of the same admission epoch.
type FixedAdmissionTicket struct {
	RunnerID    string
	RunID       string
	Sequence    int64
	Epoch       int64
	Version     int64
	State       string
	OperationID gocql.UUID
}

type fixedAdmissionEvidence struct {
	Ticket              FixedAdmissionTicket
	PreviousOperationID gocql.UUID
}

type fixedAdmissionHead struct {
	version  int64
	sequence int64
	occupied int
	queued   int64
	packed   bool
}

type fixedAdmissionHeadPayload struct {
	Queued int64
}

func OpenFixedAdmissionQueue(ctx context.Context, session *gocql.Session, keyspace string) (*FixedAdmissionQueue, error) {
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version < catalogFixedAdmissionVersion || audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB fixed admission requires a current execution catalog")
	}
	return &FixedAdmissionQueue{session: session, table: qualifiedTable(keyspace, fixedAdmissionQueueTable),
		heldIndex:    audit.Version >= catalogWorkerClaimVersion,
		packedLayout: audit.Version > 0 && isPackedFixedAdmissionCatalogRelease(audit.History[audit.Version-1])}, nil
}

func (q *FixedAdmissionQueue) query(ctx context.Context, statement string, args ...any) *gocql.Query {
	return q.session.QueryWithContext(ctx, statement, args...).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
}

func validFixedAdmissionScope(runnerID, runID string) bool {
	_, err := commandAddress(runID)
	return validRunnerID(runnerID) && err == nil
}

func validFixedAdmissionTicket(ticket FixedAdmissionTicket) bool {
	if !validFixedAdmissionScope(ticket.RunnerID, ticket.RunID) || ticket.Sequence <= 0 ||
		ticket.Epoch <= 0 || ticket.OperationID == (gocql.UUID{}) {
		return false
	}
	switch ticket.State {
	case FixedAdmissionQueued:
		return ticket.Version == 1
	case FixedAdmissionHeld, FixedAdmissionRejected:
		return ticket.Version == 2
	case FixedAdmissionReleased:
		return ticket.Version == 3
	default:
		return false
	}
}

func decodeFixedAdmissionTicket(body []byte, runnerID, runID string, version int64) (FixedAdmissionTicket, error) {
	var ticket FixedAdmissionTicket
	if json.Unmarshal(body, &ticket) != nil || !validFixedAdmissionTicket(ticket) || ticket.RunnerID != runnerID ||
		ticket.RunID != runID || ticket.Version != version {
		return FixedAdmissionTicket{}, errFixedAdmissionCorrupt
	}
	return ticket, nil
}

func (q *FixedAdmissionQueue) readHead(ctx context.Context, runnerID string) (fixedAdmissionHead, error) {
	var head fixedAdmissionHead
	var raw []byte
	stmt := "SELECT version,next_seq,occupied,receipt FROM " + q.table + " WHERE runner_id=? AND kind=? AND sequence=0 AND run_id=''"
	err := q.query(ctx, stmt, runnerID, fixedAdmissionHeadKind).Consistency(gocql.LocalSerial).
		Scan(&head.version, &head.sequence, &head.occupied, &raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return fixedAdmissionHead{}, nil
	}
	if err != nil {
		return fixedAdmissionHead{}, catalogFailure(ctx, "could not read ScyllaDB fixed admission counters")
	}
	return q.decodeAdmissionHead(head, raw)
}

func decodeFixedAdmissionHead(head fixedAdmissionHead, raw []byte) (fixedAdmissionHead, error) {
	var payload fixedAdmissionHeadPayload
	if head.version <= 0 || head.sequence <= 0 || head.version < head.sequence || head.occupied < 0 ||
		json.Unmarshal(raw, &payload) != nil || payload.Queued < 0 || payload.Queued > int64(math.MaxInt) ||
		head.sequence-int64(head.occupied) < payload.Queued {
		return fixedAdmissionHead{}, errFixedAdmissionCorrupt
	}
	head.queued = payload.Queued
	return head, nil
}

func (q *FixedAdmissionQueue) readReceiptRow(ctx context.Context, runnerID string, kind int, seq int64, key string) ([]byte, int64, bool, error) {
	var raw []byte
	var version int64
	stmt := "SELECT receipt,version FROM " + q.table + " WHERE runner_id=? AND kind=? AND sequence=? AND run_id=?"
	err := q.query(ctx, stmt, runnerID, kind, seq, key).Consistency(gocql.LocalSerial).Scan(&raw, &version)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil, 0, false, nil
	}
	if err != nil {
		return nil, 0, false, catalogFailure(ctx, "could not read ScyllaDB fixed admission proof")
	}
	return raw, version, true, nil
}

func (q *FixedAdmissionQueue) ReadTicket(ctx context.Context, runnerID, runID string) (FixedAdmissionTicket, bool, error) {
	if q.packedLayout {
		row, found, err := q.readCurrentAdmissionTicket(ctx, runnerID, runID)
		return row.ticket, found, err
	}
	return q.readAdmissionTicketAtKind(ctx, runnerID, runID, fixedAdmissionTicketKind)
}

func (q *FixedAdmissionQueue) readAdmissionTicketAtKind(ctx context.Context, runnerID, runID string, kind int) (FixedAdmissionTicket, bool, error) {
	if !validFixedAdmissionScope(runnerID, runID) {
		return FixedAdmissionTicket{}, false, errFixedAdmissionInvalid
	}
	raw, version, found, err := q.readReceiptRow(ctx, runnerID, kind, 0, runID)
	if !found || err != nil {
		return FixedAdmissionTicket{}, false, err
	}
	ticket, err := decodeFixedAdmissionTicket(raw, runnerID, runID, version)
	return ticket, err == nil, err
}

func (q *FixedAdmissionQueue) readOperation(ctx context.Context, runnerID string, op gocql.UUID) (fixedAdmissionEvidence, bool, error) {
	raw, version, found, err := q.readReceiptRow(ctx, runnerID, fixedAdmissionOperationKind, 0, op.String())
	if err != nil || !found {
		return fixedAdmissionEvidence{}, false, err
	}
	evidence, err := decodeFixedAdmissionOperation(raw, runnerID, op, version)
	return evidence, err == nil, err
}

func decodeFixedAdmissionOperation(raw []byte, runnerID string, op gocql.UUID, version int64) (fixedAdmissionEvidence, error) {
	var evidence fixedAdmissionEvidence
	if json.Unmarshal(raw, &evidence) != nil || !validFixedAdmissionTicket(evidence.Ticket) ||
		evidence.Ticket.RunnerID != runnerID || evidence.Ticket.OperationID != op || evidence.Ticket.Version != version ||
		(version == 1) != (evidence.PreviousOperationID == (gocql.UUID{})) || evidence.PreviousOperationID == op {
		return fixedAdmissionEvidence{}, errFixedAdmissionCorrupt
	}
	return evidence, nil
}

// ReadOperation returns the immutable receipt for this operation, even when
// later transitions have advanced the current ticket.
func (q *FixedAdmissionQueue) ReadOperation(ctx context.Context, runnerID string, op gocql.UUID) (FixedAdmissionTicket, bool, error) {
	if !validRunnerID(runnerID) || op == (gocql.UUID{}) {
		return FixedAdmissionTicket{}, false, errFixedAdmissionInvalid
	}
	evidence, found, err := q.readOperation(ctx, runnerID, op)
	return evidence.Ticket, found, err
}

type fixedAdmissionFIFORow struct {
	runID    string
	sequence int64
	version  int64
}

func (q *FixedAdmissionQueue) readFIFOHead(ctx context.Context, runnerID string) (fixedAdmissionFIFORow, bool, error) {
	var row fixedAdmissionFIFORow
	stmt := "SELECT sequence,run_id,version FROM " + q.table + " WHERE runner_id=? AND kind=? LIMIT 1"
	err := q.query(ctx, stmt, runnerID, fixedAdmissionFIFO).Consistency(gocql.LocalSerial).Scan(&row.sequence, &row.runID, &row.version)
	if errors.Is(err, gocql.ErrNotFound) {
		return row, false, nil
	}
	if err != nil {
		return row, false, catalogFailure(ctx, "could not read ScyllaDB fixed admission FIFO")
	}
	if row.sequence <= 0 || row.version != 1 || !validFixedAdmissionScope(runnerID, row.runID) {
		return row, false, errFixedAdmissionCorrupt
	}
	return row, true, nil
}

func (row fixedAdmissionFIFORow) matches(ticket FixedAdmissionTicket) bool {
	return ticket.State == FixedAdmissionQueued && row.runID == ticket.RunID &&
		row.sequence == ticket.Sequence && row.version == ticket.Version
}

// Head reports the oldest authoritative queued ticket. Reservation repeats
// the check against the head version in its conditional batch.
func (q *FixedAdmissionQueue) Head(ctx context.Context, runnerID string) (FixedAdmissionTicket, bool, error) {
	if !validRunnerID(runnerID) {
		return FixedAdmissionTicket{}, false, errFixedAdmissionInvalid
	}
	for range fixedAdmissionCASAttempts {
		before, err := q.readHead(ctx, runnerID)
		if err != nil || before.queued == 0 {
			return FixedAdmissionTicket{}, false, err
		}
		if before.packed {
			if ticket, found, err := q.packedFIFOHeadAtVersion(ctx, runnerID, before); err != nil || found {
				return ticket, found, err
			}
			after, err := q.readHead(ctx, runnerID)
			if err != nil {
				return FixedAdmissionTicket{}, false, err
			}
			if before.version == after.version {
				return FixedAdmissionTicket{}, false, errFixedAdmissionCorrupt
			}
			continue
		}
		row, found, err := q.readFIFOHead(ctx, runnerID)
		if err != nil {
			return FixedAdmissionTicket{}, false, err
		}
		if found {
			ticket, found, err := q.ReadTicket(ctx, runnerID, row.runID)
			if err != nil {
				return FixedAdmissionTicket{}, false, err
			}
			if found && row.matches(ticket) {
				return ticket, true, nil
			}
		}
		after, err := q.readHead(ctx, runnerID)
		if err != nil {
			return FixedAdmissionTicket{}, false, err
		}
		if before.version == after.version {
			return FixedAdmissionTicket{}, false, errFixedAdmissionCorrupt
		}
	}
	return FixedAdmissionTicket{}, false, ErrFixedAdmissionConflict
}

// Load reports queue and slot counts from the authoritative Runner head.
// Counts of running workflows require the separate run state.
func (q *FixedAdmissionQueue) Load(ctx context.Context, runnerID string) (domain.RunnerLoad, error) {
	if !validRunnerID(runnerID) {
		return domain.RunnerLoad{}, errFixedAdmissionInvalid
	}
	head, err := q.readHead(ctx, runnerID)
	return domain.RunnerLoad{OccupiedRuns: head.occupied, QueuedRuns: int(head.queued)}, err
}

// Pending reads transitions that still need confirmation in the separate
// run partition. A newer transition can supersede the pending copy while the
// original operation proof remains independently readable.
func (q *FixedAdmissionQueue) Pending(ctx context.Context, runnerID string, limit int) ([]FixedAdmissionTicket, error) {
	if !validRunnerID(runnerID) || limit <= 0 || limit > fixedAdmissionPendingLimit {
		return nil, errFixedAdmissionInvalid
	}
	stmt := "SELECT sequence,run_id,version,receipt FROM " + q.table + " WHERE runner_id=? AND kind=? LIMIT ?"
	iter := q.query(ctx, stmt, runnerID, fixedAdmissionPendingKind, limit).Consistency(gocql.LocalSerial).Iter()
	tickets := make([]FixedAdmissionTicket, 0)
	for {
		var sequence, version int64
		var id string
		var raw []byte
		if !iter.Scan(&sequence, &id, &version, &raw) {
			break
		}
		ticket, err := decodeFixedAdmissionTicket(raw, runnerID, id, version)
		if err != nil || ticket.State == FixedAdmissionQueued || ticket.Sequence != sequence {
			_ = iter.Close()
			return nil, errFixedAdmissionCorrupt
		}
		tickets = append(tickets, ticket)
	}
	if err := iter.Close(); err != nil {
		return nil, catalogFailure(ctx, "could not read ScyllaDB fixed admission pending transitions")
	}
	return tickets, nil
}
