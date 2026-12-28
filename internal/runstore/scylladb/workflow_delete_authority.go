// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

const (
	workflowDeleteControlKey = -1
	workflowDeleteOpen       = "open"
	workflowDeleteFrozen     = "frozen"
	workflowDeleteAborting   = "aborting"
	workflowDeleteAborted    = "aborted"
	workflowDeleteCommitted  = "deleted"
)

var errWorkflowDeleteStale = errors.New("ScyllaDB workflow deletion operation is no longer current")

type workflowDeletionTicket struct {
	id         string
	operation  gocql.UUID
	sequence   int64
	generation int64
	revision   int
	project    string
	shared     bool
	openEpoch  int64
}

func (ticket workflowDeletionTicket) valid() bool {
	return validProjectID(ticket.id) && ticket.operation != (gocql.UUID{}) && ticket.sequence > 0 && ticket.sequence < math.MaxInt32 &&
		ticket.generation > 0 && ticket.revision > 0 && ticket.openEpoch >= 0 && ticket.openEpoch%2 == 0 && ticket.openEpoch <= math.MaxInt64-2 &&
		(ticket.project == "" || validProjectID(ticket.project))
}

type workflowDeletionData struct {
	Phase    string `json:"phase"`
	Sequence int64  `json:"sequence"`
	Epoch    int64  `json:"open_epoch"`
	Shared   bool   `json:"shared"`
}

type workflowDeletionRecord struct {
	workflowDeletionTicket
	version int64
	phase   string
}

func (record workflowDeletionRecord) active() bool {
	return record.phase == workflowDeleteFrozen || record.phase == workflowDeleteAborting
}

func (record workflowDeletionRecord) terminal() bool {
	return record.phase == workflowDeleteAborted || record.phase == workflowDeleteCommitted
}

func (record workflowDeletionRecord) valid() bool {
	if record.phase == workflowDeleteOpen {
		return validProjectID(record.id) && record.version == 1 && record.operation != (gocql.UUID{}) && record.sequence == 0 &&
			record.generation == 0 && record.revision == 0 && record.project == "" && !record.shared && record.openEpoch == 0
	}
	if !record.workflowDeletionTicket.valid() {
		return false
	}
	switch record.phase {
	case workflowDeleteFrozen:
		return record.version == record.sequence
	case workflowDeleteAborting, workflowDeleteCommitted:
		return record.version == record.sequence+1
	case workflowDeleteAborted:
		return record.version == record.sequence+2
	default:
		return false
	}
}

func (r *WorkflowsRepo) readWorkflowDeletion(ctx context.Context, id string, key int) (workflowDeletionRecord, error) {
	record := workflowDeletionRecord{workflowDeletionTicket: workflowDeletionTicket{id: id}}
	var payload []byte
	err := r.session.QueryWithContext(ctx, "SELECT row_version,operation_id,generation,revision,project_id,payload FROM "+r.authority+
		" WHERE workflow_id=? AND generic=false AND revision_key=?", id, key).Consistency(gocql.LocalSerial).
		Scan(&record.version, &record.operation, &record.generation, &record.revision, &record.project, &payload)
	if errors.Is(err, gocql.ErrNotFound) {
		return record, nil
	}
	if err != nil {
		return workflowDeletionRecord{}, err
	}
	return decodeWorkflowDeletionRecord(record, key, payload)
}

func decodeWorkflowDeletionRecord(record workflowDeletionRecord, key int, payload []byte) (workflowDeletionRecord, error) {
	var data workflowDeletionData
	if err := json.Unmarshal(payload, &data); err != nil {
		return workflowDeletionRecord{}, errWorkflowRowInvalid
	}
	record.phase, record.sequence, record.openEpoch, record.shared = data.Phase, data.Sequence, data.Epoch, data.Shared
	if !record.valid() || key != workflowDeleteControlKey && (!record.terminal() || key != record.receiptKey()) {
		return workflowDeletionRecord{}, errWorkflowRowInvalid
	}
	return record, nil
}

func (ticket workflowDeletionTicket) receiptKey() int { return -1 - int(ticket.sequence) }

func (record workflowDeletionRecord) row(key int) (workflowRow, error) {
	payload, err := json.Marshal(workflowDeletionData{Phase: record.phase, Sequence: record.sequence, Epoch: record.openEpoch, Shared: record.shared})
	return workflowRow{id: record.id, key: key, version: record.version, generation: record.generation, revision: record.revision,
		project: record.project, op: record.operation, updatedNS: time.Now().UnixNano(), payload: payload}, err
}

func (r *WorkflowsRepo) fenceWorkflowEdit(ctx context.Context, batch *gocql.Batch, id string, operation gocql.UUID) error {
	control, err := r.readWorkflowDeletion(ctx, id, workflowDeleteControlKey)
	if err != nil {
		return err
	}
	if control.active() {
		return apperr.New(apperr.Conflict, "workflow deletion is in progress")
	}
	if control.version == 0 {
		control.operation, control.version, control.phase = operation, 1, workflowDeleteOpen
		row, err := control.row(workflowDeleteControlKey)
		if err != nil {
			return err
		}
		r.insertWorkflowRow(batch, row)
		return nil
	}
	batch.Query("UPDATE "+r.authority+" SET row_version=? WHERE workflow_id=? AND generic=false AND revision_key=? IF row_version=? AND operation_id=?",
		control.version, id, workflowDeleteControlKey, control.version, control.operation)
	return nil
}

func (r *WorkflowsRepo) beginWorkflowDeletion(ctx context.Context, expected domain.WorkflowDefinition) (workflowDeletionRecord, error) {
	if r.references.table == "" || !validProjectID(expected.ID) || expected.Generic {
		return workflowDeletionRecord{}, errWorkflowDeleteStale
	}
	operation, err := gocql.RandomUUID()
	if err != nil {
		return workflowDeletionRecord{}, err
	}
	for range workflowMaxRetries {
		record, err := r.beginWorkflowDeletionOnce(ctx, expected, operation)
		if !errors.Is(err, errWorkflowRetry) {
			return record, err
		}
	}
	return workflowDeletionRecord{}, errWorkflowDeleteStale
}

func (r *WorkflowsRepo) beginWorkflowDeletionOnce(ctx context.Context, expected domain.WorkflowDefinition,
	operation gocql.UUID,
) (workflowDeletionRecord, error) {
	heads, err := r.heads(ctx, expected.ID)
	if err != nil {
		return workflowDeletionRecord{}, err
	}
	if heads.generic.live() {
		return workflowDeletionRecord{}, errWorkflowDeleteStale
	}
	current, err := heads.regular.definition()
	if err != nil {
		return workflowDeletionRecord{}, err
	}
	if err := workflowstore.CheckSnapshot(&expected, current); err != nil {
		return workflowDeletionRecord{}, err
	}
	control, err := r.readWorkflowDeletion(ctx, expected.ID, workflowDeleteControlKey)
	if err != nil {
		return workflowDeletionRecord{}, err
	}
	if control.active() {
		if control.generation == heads.regular.generation && control.revision == current.Revision &&
			control.project == current.ProjectID && control.shared == current.Shared {
			return control, nil
		}
		return workflowDeletionRecord{}, errWorkflowDeleteStale
	}
	epoch := int64(0)
	if control.generation == heads.regular.generation {
		if control.phase != workflowDeleteAborted {
			return workflowDeletionRecord{}, errWorkflowRowInvalid
		}
		epoch = control.openEpoch + 2
	}
	next := workflowDeletionRecord{workflowDeletionTicket: workflowDeletionTicket{
		id: expected.ID, operation: operation, sequence: control.version + 1, generation: heads.regular.generation,
		revision: current.Revision, project: current.ProjectID, shared: current.Shared, openEpoch: epoch,
	}, version: control.version + 1, phase: workflowDeleteFrozen}
	batch := r.workflowWriteBatch(ctx)
	r.guardWorkflowHead(batch, heads.regular)
	r.requireGenericHead(batch, heads.generic, operation)
	return next, r.writeWorkflowDeletion(ctx, batch, control, next)
}

func (r *WorkflowsRepo) findWorkflowDeletionReceipt(ctx context.Context, ticket workflowDeletionTicket) (workflowDeletionRecord, error) {
	if !ticket.valid() {
		return workflowDeletionRecord{}, errWorkflowDeleteStale
	}
	record, err := r.readWorkflowDeletion(ctx, ticket.id, ticket.receiptKey())
	if err == nil && record.version != 0 && record.workflowDeletionTicket != ticket {
		return workflowDeletionRecord{}, errWorkflowDeleteStale
	}
	return record, err
}

// advanceWorkflowDeletion is the private authority mutation path. The
// coordinator proves the shard result before asking for a terminal write.
func (r *WorkflowsRepo) advanceWorkflowDeletion(ctx context.Context, ticket workflowDeletionTicket,
	phase string,
) (workflowDeletionRecord, error) {
	if r.references.table == "" || !ticket.valid() {
		return workflowDeletionRecord{}, errWorkflowDeleteStale
	}
	receipt, err := r.findWorkflowDeletionReceipt(ctx, ticket)
	if err != nil || receipt.version != 0 {
		return receipt, err
	}
	current, err := r.readWorkflowDeletion(ctx, ticket.id, workflowDeleteControlKey)
	if err != nil {
		return workflowDeletionRecord{}, err
	}
	if current.workflowDeletionTicket != ticket {
		return workflowDeletionRecord{}, errWorkflowDeleteStale
	}
	if current.terminal() {
		return workflowDeletionRecord{}, errWorkflowRowInvalid
	}
	if current.phase == phase {
		return current, nil
	}
	if current.phase != workflowDeleteFrozen || phase != workflowDeleteCommitted && phase != workflowDeleteAborting {
		if current.phase != workflowDeleteAborting || phase != workflowDeleteAborted {
			return workflowDeletionRecord{}, errWorkflowDeleteStale
		}
	}
	next := current
	next.version++
	next.phase = phase
	batch := r.workflowWriteBatch(ctx)
	if phase == workflowDeleteCommitted {
		heads, err := r.heads(ctx, ticket.id)
		if err != nil {
			return workflowDeletionRecord{}, err
		}
		definition, err := heads.regular.definition()
		if err != nil || heads.generic.live() || heads.regular.generation != ticket.generation || definition.Revision != ticket.revision ||
			definition.ProjectID != ticket.project || definition.Shared != ticket.shared {
			return workflowDeletionRecord{}, errors.Join(errWorkflowDeleteStale, err)
		}
		tombstone, err := advanceWorkflowRow(heads.regular)
		if err != nil {
			return workflowDeletionRecord{}, err
		}
		tombstone.deleted, tombstone.payload, tombstone.updatedNS = true, nil, time.Now().UnixNano()
		r.updateWorkflowHead(batch, heads.regular, tombstone)
		r.requireGenericHead(batch, heads.generic, ticket.operation)
		latest := heads.regular
		latest.key, latest.op, latest.updatedNS = latest.revision, ticket.operation, tombstone.updatedNS
		r.insertWorkflowRow(batch, latest)
	}
	return next, r.writeWorkflowDeletion(ctx, batch, current, next)
}

func (r *WorkflowsRepo) writeWorkflowDeletion(ctx context.Context, batch *gocql.Batch, previous, next workflowDeletionRecord) error {
	if !next.valid() {
		return errWorkflowRowInvalid
	}
	row, err := next.row(workflowDeleteControlKey)
	if err != nil {
		return err
	}
	if previous.version == 0 {
		r.insertWorkflowRow(batch, row)
	} else {
		batch.Query("UPDATE "+r.authority+" SET row_version=?,generation=?,revision=?,project_id=?,operation_id=?,updated_ns=?,payload=?"+
			" WHERE workflow_id=? AND generic=false AND revision_key=? IF row_version=? AND operation_id=?",
			row.version, row.generation, row.revision, row.project, row.op, row.updatedNS, row.payload,
			row.id, row.key, previous.version, previous.operation)
	}
	proofKey := workflowDeleteControlKey
	if next.terminal() {
		proofKey = next.receiptKey()
		receipt := row
		receipt.key = proofKey
		r.insertWorkflowRow(batch, receipt)
	}
	applied, rows, err := r.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if rows != nil {
		err = errors.Join(err, rows.Close())
	}
	if applied && err == nil {
		return nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	observed, readErr := r.readWorkflowDeletion(proof, next.id, proofKey)
	if readErr == nil && observed == next {
		return nil
	}
	if err != nil || readErr != nil {
		return errors.Join(ErrWorkflowCommitUnknown, err, readErr)
	}
	return errWorkflowRetry
}
