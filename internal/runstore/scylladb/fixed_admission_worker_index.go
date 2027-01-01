// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

// ListHeld returns reservation candidates in their durable sequence order. The
// cursor advances across stale candidates too. A Worker must claim through the
// run coordinator, since an index row alone is never an execution grant.
func (q *FixedAdmissionQueue) ListHeld(ctx context.Context, runnerID string, after int64, limit int) ([]FixedAdmissionTicket, int64, error) {
	if !q.heldIndex || !validRunnerID(runnerID) || after < 0 || limit <= 0 || limit > fixedAdmissionPendingLimit {
		return nil, after, errFixedAdmissionInvalid
	}
	stmt := "SELECT sequence,run_id,version,receipt FROM " + q.table +
		" WHERE runner_id=? AND kind=? AND sequence>? LIMIT ?"
	rows := q.query(ctx, stmt, runnerID, fixedAdmissionHeldKind, after, limit).Consistency(gocql.LocalSerial).Iter()
	candidates := make([]FixedAdmissionTicket, 0, limit)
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
			_ = rows.Close()
			return nil, after, errFixedAdmissionCorrupt
		}
		next = seq
		candidates = append(candidates, ticket)
	}
	if err := rows.Close(); err != nil {
		return nil, after, catalogFailure(ctx, "could not read ScyllaDB fixed Worker candidates")
	}
	out := make([]FixedAdmissionTicket, 0, len(candidates))
	for page := range slices.Chunk(candidates, packedAdmissionWidth) {
		if !q.packedLayout || len(page) == 1 {
			for _, ticket := range page {
				live, found, err := q.ReadTicket(ctx, runnerID, ticket.RunID)
				if err != nil {
					return nil, after, err
				}
				if found && live == ticket {
					out = append(out, ticket)
				}
			}
			continue
		}
		variants, err := q.readHeldTicketVariants(ctx, runnerID, page)
		if err != nil {
			return nil, after, err
		}
		for _, ticket := range page {
			live, found, err := q.resolveAdmissionTicketVariants(ctx, ticket.RunID, variants[ticket.RunID])
			if err != nil {
				return nil, after, err
			}
			if found && live.ticket == ticket {
				out = append(out, ticket)
			}
		}
	}
	return out, next, nil
}

// Validate a page of held hints together, at LOCAL_SERIAL in one Runner
// partition. Each hint must still match the exact current ticket and epoch.
func (q *FixedAdmissionQueue) readHeldTicketVariants(ctx context.Context, runner string,
	candidates []FixedAdmissionTicket,
) (map[string]admissionTicketVariants, error) {
	variants := make(map[string]admissionTicketVariants, len(candidates))
	ids := make(map[fixedEnqueueRowKey]string, 3*len(candidates))
	args := make([]any, 1, 1+6*len(candidates))
	args[0] = runner
	for _, candidate := range candidates {
		id := candidate.RunID
		if _, duplicate := variants[id]; duplicate {
			continue
		}
		variants[id] = admissionTicketVariants{}
		keys := [3]fixedEnqueueRowKey{
			{kind: fixedAdmissionTicketKind, id: id},
			{kind: packedAdmissionAutoTicketKind, id: id},
			{kind: fixedAdmissionOperationKind, id: packedAdmissionInitialOperation(id).String()},
		}
		for _, key := range keys {
			if _, duplicate := ids[key]; duplicate {
				return nil, errFixedAdmissionCorrupt
			}
			ids[key] = id
			args = append(args, key.kind, key.id)
		}
	}
	stmt := "SELECT kind,run_id,version,receipt,ticket_version,current_ticket,page_first_seq FROM " + q.table +
		" WHERE runner_id=? AND (kind,sequence,run_id) IN (" + strings.Repeat("(?,0,?),", len(ids)-1) + "(?,0,?))"
	rows := q.query(ctx, stmt, args...).Consistency(gocql.LocalSerial).Iter()
	for {
		var key fixedEnqueueRowKey
		var version, currentVersion, first int64
		var receipt, current []byte
		if !rows.Scan(&key.kind, &key.id, &version, &receipt, &currentVersion, &current, &first) {
			break
		}
		id, expected := ids[key]
		if !expected {
			return nil, errors.Join(errFixedAdmissionCorrupt, rows.Close())
		}
		delete(ids, key)
		entry := variants[id]
		if err := entry.decode(runner, id, key.kind, version, currentVersion, first, receipt, current); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		variants[id] = entry
	}
	if err := rows.Close(); err != nil {
		return nil, catalogFailure(ctx, "could not read ScyllaDB held ticket variants")
	}
	return variants, nil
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
