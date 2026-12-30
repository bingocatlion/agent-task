// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

const workflowRunReferenceKind = "run-dispatch"

// The primary Run command version identifies the exact opportunity to publish:
// its initial insert or one replacement of an abandoned project-auto command.
type workflowRunLocator struct {
	Project string `json:"project"`
	Key     string `json:"key"`
	Version int64  `json:"version"`
}

type runWorkflowReference struct {
	partition workflowReferencePartition
	receipt   workflowReferenceReceipt
	version   int64
}

func workflowRunCommand(locator workflowRunLocator, scope workflowReferencePartition,
	fingerprint string,
) (workflowReferenceCommand, error) {
	if _, err := RunIDForDispatch(locator.Project, locator.Key); err != nil || locator.Version < 1 {
		return workflowReferenceCommand{}, errWorkflowReferenceInvalid
	}
	key, err := json.Marshal(locator)
	if err != nil {
		return workflowReferenceCommand{}, err
	}
	digest := sha256.Sum256([]byte(fingerprint))
	command := workflowReferenceCommand{kind: workflowRunReferenceKind, key: string(key), fingerprint: fmt.Sprintf("%x", digest)}
	command.op = workflowRunOperation(scope, command)
	return command, nil
}

func workflowRunOperation(scope workflowReferencePartition, command workflowReferenceCommand) gocql.UUID {
	return admissionOperation(scope.workflow, scope.generation, workflowRunReferenceKind+"\x00"+command.key+"\x00"+command.fingerprint)
}

func (r *RunsRepo) reserveWorkflowRunReference(ctx context.Context, next runCommand) (*runWorkflowReference, error) {
	workflows := r.workflowReferences
	part, epoch, err := workflows.workflowReferenceTarget(ctx, next.run.WorkflowID, next.projectID, &next.run.WorkflowSnapshot)
	if err != nil || part.generation == 0 {
		return nil, err
	}
	command, err := workflowRunCommand(workflowRunLocator{Project: next.projectID, Key: next.key, Version: next.version}, part, next.fingerprint)
	if err != nil {
		return nil, err
	}
	_, part.shard = command.address()
	receipt, err := workflows.references.reserveOpenWorkflowReference(ctx, part, epoch, command)
	if err != nil {
		return nil, err
	}
	return &runWorkflowReference{partition: part, receipt: receipt, version: next.version}, nil
}

func (r *WorkflowsRepo) workflowReferenceTarget(ctx context.Context, id, project string,
	expected *domain.WorkflowDefinition,
) (workflowReferencePartition, int64, error) {
	heads, controlRow, err := r.readWorkflowReferenceRows(ctx, id)
	if err != nil {
		return workflowReferencePartition{}, 0, err
	}
	head := heads.effective()
	current, err := head.definition()
	if err != nil {
		return workflowReferencePartition{}, 0, err
	}
	if err := workflowstore.CheckSnapshot(expected, current); err != nil {
		return workflowReferencePartition{}, 0, err
	}
	if current.Generic {
		return workflowReferencePartition{}, 0, nil // generic templates cannot enter the delete coordinator
	}
	if current.ProjectID != "" && current.ProjectID != project && !current.Shared {
		return workflowReferencePartition{}, 0, runstore.ErrRunDispatchForbidden
	}
	var control workflowDeletionRecord
	if controlRow != nil {
		control, err = decodeWorkflowDeletionRecord(workflowDeletionRecord{
			workflowDeletionTicket: workflowDeletionTicket{id: id, operation: controlRow.op,
				generation: controlRow.generation, revision: controlRow.revision, project: controlRow.project},
			version: controlRow.version,
		}, workflowDeleteControlKey, controlRow.payload)
		if err != nil {
			return workflowReferencePartition{}, 0, err
		}
	}
	var epoch int64
	if control.generation == head.generation && control.phase == workflowDeleteAborted {
		epoch = control.openEpoch + 2
	} else if control.generation >= head.generation {
		return workflowReferencePartition{}, 0, errWorkflowReferenceStale
	}
	return workflowReferencePartition{workflow: head.id, generation: head.generation}, epoch, nil
}

func (r *WorkflowsRepo) readWorkflowReferenceRows(ctx context.Context, id string) (workflowHeads, *workflowRow, error) {
	// workflow_id is the partition key. Read the two heads and deletion
	// control in one Paxos read, excluding revision history and receipts.
	stmt := "SELECT generic,revision_key," + workflowColumns + " FROM " + r.authority +
		" WHERE workflow_id=? AND (generic,revision_key) IN ((true,0),(false,0),(false,?))"
	iter := r.session.QueryWithContext(ctx, stmt, id, workflowDeleteControlKey).
		Consistency(gocql.LocalSerial).PageSize(4).Iter()
	var heads workflowHeads
	var control *workflowRow
	for {
		row := workflowRow{id: id}
		if !iter.Scan(&row.generic, &row.key, &row.version, &row.generation, &row.revision, &row.project,
			&row.deleted, &row.op, &row.updatedNS, &row.payload) {
			break
		}
		if !row.generic && row.key == workflowDeleteControlKey && control == nil {
			control = &row
			continue
		}
		if row.key != 0 || row.check() != nil {
			return workflowHeads{}, nil, errors.Join(errWorkflowRowInvalid, iter.Close())
		}
		if row.generic && !heads.generic.exists() {
			heads.generic = row
		} else if !row.generic && !heads.regular.exists() {
			heads.regular = row
		} else {
			return workflowHeads{}, nil, errors.Join(errWorkflowRowInvalid, iter.Close())
		}
	}
	return heads, control, iter.Close()
}

func (f workflowReferenceFence) reserveOpenWorkflowReference(ctx context.Context, part workflowReferencePartition,
	epoch int64, command workflowReferenceCommand,
) (workflowReferenceReceipt, error) {
	receipt, err := f.reserve(ctx, part, epoch, command)
	if errors.Is(err, errWorkflowReferenceStale) && epoch == 0 {
		// An untouched shard starts at epoch zero. The conditional insert
		// cannot reopen a shard another API already froze or restored.
		if observed, readErr := f.head(ctx, part); errors.Is(readErr, gocql.ErrNotFound) {
			if err := f.initialize(ctx, part); err != nil {
				return workflowReferenceReceipt{}, err
			}
			receipt, err = f.reserve(ctx, part, epoch, command)
		} else if readErr != nil {
			return workflowReferenceReceipt{}, readErr
		} else if observed.epoch == epoch && !observed.closed {
			receipt, err = f.reserve(ctx, part, epoch, command)
		}
	}
	return receipt, err
}

func (r *RunsRepo) settleWorkflowRunReference(ctx context.Context, ref *runWorkflowReference, observed runCommand) error {
	if ref == nil {
		return nil
	}
	if observed.version < ref.version {
		return errWorkflowDeletePending
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return r.workflowReferences.references.settleConfirmed(proof, ref.partition, ref.receipt.command)
}

// recoverWorkflowRunReference closes only the exact missing primary slot.
// If publication wins the race, its authoritative Run remains visible to the
// deletion check. A later Run version cannot be sealed by an older receipt.
func (r *RunsRepo) recoverWorkflowRunReference(ctx context.Context, part workflowReferencePartition,
	receipt workflowReferenceReceipt,
) error {
	command := receipt.command
	if command.kind != workflowRunReferenceKind {
		return errWorkflowDeletePending
	}
	var locator workflowRunLocator
	if err := json.Unmarshal([]byte(command.key), &locator); err != nil || locator.Version < 1 ||
		command.op != workflowRunOperation(part, command) {
		return errWorkflowReferenceInvalid
	}
	id, err := RunIDForDispatch(locator.Project, locator.Key)
	if err != nil {
		return errWorkflowReferenceInvalid
	}
	address, err := commandAddress(id)
	if err != nil {
		return errWorkflowReferenceInvalid
	}
	observed, err := r.readCommandView(ctx, address, false)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || err == nil && observed.version < locator.Version {
		dispatch := runstore.Dispatch{ProjectID: locator.Project, DispatchKey: locator.Key}
		observed, _, err = r.reserveAuthorizedCommandOnce(ctx, dispatch, nil, nil, locator.Version)
	}
	if err != nil {
		return err
	}
	if observed.address != address || observed.projectID != locator.Project || observed.key != locator.Key || observed.version < locator.Version {
		return errWorkflowReferenceInvalid
	}
	if err := r.requireMySQLDispatchVisibility(ctx, observed); err != nil {
		return err
	}
	return r.settleWorkflowRunReference(ctx, &runWorkflowReference{partition: part, receipt: receipt, version: locator.Version}, observed)
}

func (f workflowReferenceFence) recoverPendingWorkflowReferences(ctx context.Context, part workflowReferencePartition,
	frozen workflowReferenceHead, recover func(context.Context, workflowReferenceReceipt) error,
) (err error) {
	rows := f.session.QueryWithContext(ctx, "SELECT entry_key,operation_id FROM "+f.table+
		" WHERE workflow_id=? AND generation=? AND shard=? AND kind=?",
		part.workflow, part.generation, part.shard, workflowReferencePendingKind).Consistency(gocql.LocalQuorum).PageSize(workflowReadPage).Iter()
	defer func() { err = errors.Join(err, rows.Close()) }()
	var key string
	var operation gocql.UUID
	unresolved := false
	for rows.Scan(&key, &operation) {
		head, err := f.head(ctx, part)
		if err != nil || head != frozen {
			return errors.Join(errWorkflowReferenceStale, err)
		}
		receipt, err := f.readReceipt(ctx, part, key)
		if err != nil {
			return err
		}
		if receipt.command.op != operation {
			return errWorkflowReferenceInvalid
		}
		if !receipt.settled {
			if err := recover(ctx, receipt); errors.Is(err, errWorkflowDeletePending) {
				unresolved = true
			} else if err != nil {
				return err
			}
		}
	}
	if unresolved {
		return errWorkflowDeletePending
	}
	return nil
}
