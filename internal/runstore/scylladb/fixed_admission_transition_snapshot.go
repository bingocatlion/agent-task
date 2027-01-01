// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"

	"github.com/gocql/gocql"
)

type admissionTransitionSnapshot struct {
	head   fixedAdmissionHead
	ticket currentAdmissionTicket
	replay fixedAdmissionEvidence
}

func (q *FixedAdmissionQueue) readAdmissionTransition(ctx context.Context, head fixedAdmissionHeadStore, kind int,
	runner, runID string, op gocql.UUID,
) (admissionTransitionSnapshot, error) {
	if native, ok := head.(*FixedAdmissionQueue); ok && native == q && q.packedLayout {
		return q.readPackedAdmissionTransition(ctx, runner, runID, op)
	}
	var result admissionTransitionSnapshot
	proof, found, err := q.readOperation(ctx, runner, op)
	if err != nil || found {
		result.replay = proof
		return result, err
	}
	result.head, err = head.readHead(ctx, runner)
	if err != nil {
		return result, err
	}
	if result.head.packed {
		result.ticket, _, err = q.readCurrentAdmissionTicket(ctx, runner, runID)
	} else {
		result.ticket.kind = kind
		result.ticket.ticket, _, err = q.readAdmissionTicketAtKind(ctx, runner, runID, kind)
	}
	return result, err
}

// Read the exact operation, head and ticket variants in one serial read of
// the Runner partition. The following batch still conditionally checks the
// head and ticket that this read observed.
func (q *FixedAdmissionQueue) readPackedAdmissionTransition(ctx context.Context, runner, runID string,
	op gocql.UUID,
) (admissionTransitionSnapshot, error) {
	const projection = "SELECT kind,run_id,version,next_seq,occupied,receipt,ticket_version,current_ticket,page_first_seq FROM "
	statement := projection + q.table +
		" WHERE runner_id=? AND (kind,sequence,run_id) IN ((?,0,?),(?,0,?),(?,0,?),(?,0,?),(?,0,?))"
	opID := op.String()
	initialID := packedAdmissionInitialOperation(runID).String()
	iter := q.query(ctx, statement, runner, fixedAdmissionHeadKind, "", fixedAdmissionOperationKind, opID,
		fixedAdmissionTicketKind, runID, packedAdmissionAutoTicketKind, runID, fixedAdmissionOperationKind, initialID).
		Consistency(gocql.LocalSerial).Iter()

	type transitionRow struct {
		kind                      int
		id                        string
		head                      fixedAdmissionHead
		currentVersion, pageFirst int64
		receipt, current          []byte
	}
	var result admissionTransitionSnapshot
	var variants admissionTicketVariants
	var headErr, legacyErr, packedErr, replayErr error
	for {
		var row transitionRow
		if !iter.Scan(&row.kind, &row.id, &row.head.version, &row.head.sequence, &row.head.occupied, &row.receipt,
			&row.currentVersion, &row.current, &row.pageFirst) {
			break
		}
		switch {
		case row.kind == fixedAdmissionOperationKind && row.id == opID:
			result.replay, replayErr = decodeFixedAdmissionOperation(row.receipt, runner, op, row.head.version)
		case row.kind == fixedAdmissionHeadKind && row.id == "":
			result.head, headErr = q.decodeAdmissionHead(row.head, row.receipt)
		case row.kind == fixedAdmissionTicketKind && row.id == runID:
			legacyErr = variants.decode(runner, runID, row.kind, row.head.version, row.currentVersion, row.pageFirst,
				row.receipt, row.current)
		case row.kind == packedAdmissionAutoTicketKind && row.id == runID,
			row.kind == fixedAdmissionOperationKind && row.id == initialID:
			if err := variants.decode(runner, runID, row.kind, row.head.version, row.currentVersion, row.pageFirst,
				row.receipt, row.current); err != nil {
				packedErr = err
			}
		default:
			packedErr = errFixedAdmissionCorrupt
		}
	}
	if err := iter.Close(); err != nil {
		return result, catalogFailure(ctx, "could not read ScyllaDB fixed admission transition")
	}
	// An exact retry resolves from its immutable receipt, even after later
	// transitions have changed the head or ticket.
	if replayErr != nil || result.replay.Ticket.Version != 0 {
		return result, replayErr
	}
	if headErr != nil {
		return result, headErr
	}
	if legacyErr != nil {
		return result, legacyErr
	}
	if !result.head.packed {
		result.ticket = currentAdmissionTicket{ticket: variants.legacy, kind: fixedAdmissionTicketKind}
		return result, nil
	}
	if packedErr != nil {
		return result, packedErr
	}
	var err error
	result.ticket, _, err = q.resolveAdmissionTicketVariants(ctx, runID, variants)
	return result, err
}
