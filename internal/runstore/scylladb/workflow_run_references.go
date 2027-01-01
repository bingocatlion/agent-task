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

type preparedWorkflowRunReference struct {
	partition  workflowReferencePartition
	epoch      int64
	command    workflowReferenceCommand
	version    int64
	headAbsent bool
}

func (r *RunsRepo) prepareWorkflowRunReference(ctx context.Context, next runCommand) (*preparedWorkflowRunReference, error) {
	part, epoch, err := r.workflowReferences.workflowReferenceTarget(ctx, next.run.WorkflowID, next.projectID, &next.run.WorkflowSnapshot)
	if err != nil || part.generation == 0 {
		return nil, err
	}
	command, err := workflowRunCommand(workflowRunLocator{Project: next.projectID, Key: next.key, Version: next.version}, part, next.fingerprint)
	if err != nil {
		return nil, err
	}
	_, part.shard = command.address()
	return &preparedWorkflowRunReference{partition: part, epoch: epoch, command: command, version: next.version}, nil
}

func (r *RunsRepo) reserveWorkflowRunReference(ctx context.Context, prepared *preparedWorkflowRunReference) (*runWorkflowReference, error) {
	if prepared == nil {
		return nil, nil
	}
	mark := fixedAdmissionSubmitTimer(ctx)
	receipt, err := r.workflowReferences.references.reservePreparedWorkflowReference(ctx, prepared.partition,
		prepared.epoch, prepared.command, prepared.headAbsent)
	mark("command_workflow_guard")
	if err != nil {
		return nil, err
	}
	return &runWorkflowReference{partition: prepared.partition, receipt: receipt, version: prepared.version}, nil
}

func (r *WorkflowsRepo) workflowReferenceTarget(ctx context.Context, id, project string,
	expected *domain.WorkflowDefinition,
) (workflowReferencePartition, int64, error) {
	// The live heads and deletion control occupy the same partition. Share
	// a single serial read only with callers present before it starts.
	rows, err := r.referenceReads.Do(ctx, id, r.referenceAuthority)
	if err != nil {
		return workflowReferencePartition{}, 0, err
	}
	head := rows.heads.effective()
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
	if row := rows.deletion; row != nil {
		control, err = decodeWorkflowDeletionRecord(workflowDeletionRecord{
			workflowDeletionTicket: workflowDeletionTicket{id: row.id, operation: row.op,
				generation: row.generation, revision: row.revision, project: row.project},
			version: row.version,
		}, workflowDeleteControlKey, row.payload)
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

func (f workflowReferenceFence) reserveOpenWorkflowReference(ctx context.Context, part workflowReferencePartition,
	epoch int64, command workflowReferenceCommand,
) (workflowReferenceReceipt, error) {
	return f.reservePreparedWorkflowReference(ctx, part, epoch, command, false)
}

func (f workflowReferenceFence) reservePreparedWorkflowReference(ctx context.Context, part workflowReferencePartition,
	epoch int64, command workflowReferenceCommand, headAbsent bool,
) (workflowReferenceReceipt, error) {
	if epoch == 0 && !f.headHints.contains(part) {
		if !headAbsent {
			_, err := f.readHead(ctx, part, gocql.LocalQuorum)
			headAbsent = errors.Is(err, gocql.ErrNotFound)
		}
		// The quorum read only picks a write path. The absent-head CAS
		// still fences a concurrent creation or freeze.
		if headAbsent {
			receipt, err := f.reserveWithHead(ctx, part, epoch, command, true)
			if !errors.Is(err, errWorkflowReferenceStale) {
				return receipt, err
			}
		}
	}
	receipt, err := f.reserve(ctx, part, epoch, command)
	if errors.Is(err, errWorkflowReferenceStale) && epoch == 0 {
		// An untouched shard starts at epoch zero. The conditional insert
		// cannot reopen a shard another API already froze or restored.
		if observed, readErr := f.head(ctx, part); errors.Is(readErr, gocql.ErrNotFound) {
			receipt, err = f.reserveWithHead(ctx, part, epoch, command, true)
			if errors.Is(err, errWorkflowReferenceStale) {
				// Another request may have installed the head first. The
				// normal reservation still requires the same open epoch.
				receipt, err = f.reserve(ctx, part, epoch, command)
			}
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
