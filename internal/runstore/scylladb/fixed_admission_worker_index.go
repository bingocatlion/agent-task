// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

// ListHeld returns reservation candidates in their durable sequence order. The
// cursor advances across stale candidates too. A Worker must claim through the
// run coordinator, since an index row alone is never an execution grant.
func (q *FixedAdmissionQueue) ListHeld(ctx context.Context, runnerID string, after int64, limit int) ([]FixedAdmissionTicket, int64, error) {
	return q.listHeld(ctx, runnerID, after, limit, q.ReadTicket)
}

func (q *FixedAdmissionQueue) listHeld(ctx context.Context, runnerID string, after int64, limit int,
	readTicket func(context.Context, string, string) (FixedAdmissionTicket, bool, error),
) ([]FixedAdmissionTicket, int64, error) {
	if !q.heldIndex || !validRunnerID(runnerID) || after < 0 || limit <= 0 || limit > fixedAdmissionPendingLimit {
		return nil, after, errFixedAdmissionInvalid
	}
	stmt := "SELECT sequence,run_id,version,receipt FROM " + q.table +
		" WHERE runner_id=? AND kind=? AND sequence>? LIMIT ?"
	rows := q.query(ctx, stmt, runnerID, fixedAdmissionHeldKind, after, limit).Consistency(gocql.LocalSerial).Iter()
	out := make([]FixedAdmissionTicket, 0, limit)
	next := after
	for {
		var seq, version int64
		var runID string
		var raw []byte
		if !rows.Scan(&seq, &runID, &version, &raw) {
			break
		}
		ticket, err := decodeFixedAdmissionTicket(raw, runnerID, runID, version)
		if err != nil || seq <= next || ticket.Sequence != seq || ticket.State != FixedAdmissionHeld {
			rows.Close()
			return nil, after, errFixedAdmissionCorrupt
		}
		next = seq
		live, found, err := readTicket(ctx, runnerID, runID)
		if err != nil {
			rows.Close()
			return nil, after, err
		}
		if found && live == ticket {
			out = append(out, ticket)
		}
	}
	if err := rows.Close(); err != nil {
		return nil, after, catalogFailure(ctx, "could not read ScyllaDB fixed Worker candidates")
	}
	return out, next, nil
}

// Only the explicit migration traverses historical ticket rows. Existing
// counters, tickets, operations and run graphs remain untouched.
func (db catalogDB) populateWorkerClaimIndex(ctx context.Context) error {
	q := &FixedAdmissionQueue{session: db.session, table: qualifiedTable(db.keyspace, fixedAdmissionQueueTable)}
	group, scanCtx := errgroup.WithContext(ctx)
	group.SetLimit(8)
	stmt := "SELECT runner_id,kind,sequence,run_id,version,receipt FROM " + q.table
	rows := q.query(scanCtx, stmt).Consistency(gocql.LocalQuorum).PageSize(128).Iter()
	for scanCtx.Err() == nil {
		var runnerID, runID string
		var kind int
		var seq, version int64
		var raw []byte
		if !rows.Scan(&runnerID, &kind, &seq, &runID, &version, &raw) {
			break
		}
		if kind != fixedAdmissionTicketKind {
			continue
		}
		group.Go(func() error {
			ticket, err := decodeFixedAdmissionTicket(raw, runnerID, runID, version)
			if seq != 0 || err != nil {
				return errFixedAdmissionCorrupt
			}
			if ticket.State != FixedAdmissionHeld {
				return nil
			}
			return q.stageHistoricalWorkerCandidate(scanCtx, ticket)
		})
	}
	scanErr := rows.Close()
	if err := group.Wait(); err != nil {
		return err
	}
	if scanErr != nil {
		return scanErr
	}
	return ctx.Err()
}

func (q *FixedAdmissionQueue) stageHistoricalWorkerCandidate(ctx context.Context, ticket FixedAdmissionTicket) error {
	current, found, err := q.ReadTicket(ctx, ticket.RunnerID, ticket.RunID)
	if err != nil || !found || current != ticket {
		return err
	}
	payload, err := json.Marshal(ticket)
	if err != nil {
		return err
	}
	stmt := "INSERT INTO " + q.table +
		" (runner_id,kind,sequence,run_id,version,receipt) VALUES (?,?,?,?,?,?) IF NOT EXISTS"
	applied, writeErr := q.query(ctx, stmt, ticket.RunnerID, fixedAdmissionHeldKind, ticket.Sequence, ticket.RunID, ticket.Version, payload).
		Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).MapScanCAS(make(map[string]any))
	if writeErr == nil && applied {
		return nil
	}
	raw, version, exists, err := q.readReceiptRow(ctx, ticket.RunnerID, fixedAdmissionHeldKind, ticket.Sequence, ticket.RunID)
	observed, decoded := decodeFixedAdmissionTicket(raw, ticket.RunnerID, ticket.RunID, version)
	if err == nil && exists && decoded == nil && observed == ticket {
		return nil
	}
	return catalogFailure(ctx, "could not confirm the historical fixed Worker candidate")
}
