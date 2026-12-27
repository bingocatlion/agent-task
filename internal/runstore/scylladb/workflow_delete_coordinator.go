// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

var errWorkflowDeletePending = errors.New("ScyllaDB workflow deletion is waiting for original command receipts")

// resumeWorkflowDeletion is deliberately internal until every reference
// producer participates in the fence. Retrying an ambiguous result requires
// the original ticket, including after the workflow ID has been recreated.
func (r *WorkflowsRepo) resumeWorkflowDeletion(ctx context.Context, ticket workflowDeletionTicket,
	runs runstore.WorkflowRunReader, issues issuestore.WorkflowBindingReader,
) (workflowDeletionRecord, error) {
	if r.references.table == "" || !ticket.valid() || runs == nil || issues == nil {
		return workflowDeletionRecord{}, errWorkflowDeleteStale
	}
	receipt, err := r.findWorkflowDeletionReceipt(ctx, ticket)
	if err != nil || receipt.version != 0 {
		return receipt, err
	}
	record, err := r.readWorkflowDeletion(ctx, ticket.id, workflowDeleteControlKey)
	if err != nil {
		return workflowDeletionRecord{}, err
	}
	if record.workflowDeletionTicket != ticket || !record.active() {
		receipt, err := r.findWorkflowDeletionReceipt(ctx, ticket)
		if err != nil || receipt.version != 0 {
			return receipt, err
		}
		return workflowDeletionRecord{}, errWorkflowDeleteStale
	}
	if record.phase == workflowDeleteAborting {
		return r.reopenWorkflowReferences(ctx, ticket)
	}
	if err := walkWorkflowReferenceShards(ctx, ticket, func(ctx context.Context, part workflowReferencePartition) error {
		return r.references.freezeWorkflowShard(ctx, ticket, part)
	}); err != nil {
		return record, err
	}
	frozen := ticket.frozenHead()
	if err := walkWorkflowReferenceShards(ctx, ticket, func(ctx context.Context, part workflowReferencePartition) error {
		drained, err := r.references.drained(ctx, part, frozen)
		if err != nil || drained {
			return err
		}
		if err := r.references.recoverPendingWorkflowReferences(ctx, part, frozen, func(ctx context.Context, receipt workflowReferenceReceipt) error {
			switch receipt.command.kind {
			case workflowRunReferenceKind:
				store, ok := runs.(*RunsRepo)
				if ok && store.workflowReferences != nil && store.session == r.session && store.workflowReferences.references.table == r.references.table {
					return store.recoverWorkflowRunReference(ctx, part, receipt)
				}
			case workflowIssueReferenceKind:
				store, ok := issues.(*IssuesRepo)
				if ok && store.workflowReferences != nil && store.session == r.session && store.workflowReferences.references.table == r.references.table {
					return store.recoverWorkflowIssueReference(ctx, part, receipt.command)
				}
			case workflowIssueDispatchReferenceKind:
				store, ok := issues.(*IssuesRepo)
				runAuthority, native := runs.(*RunsRepo)
				if ok && native && store.workflowReferences != nil && store.session == r.session &&
					store.workflowReferences.references.table == r.references.table && runAuthority.session == r.session &&
					issueAuthorityForCommands(runAuthority.table) == store.authority {
					return store.recoverWorkflowIssueDispatchReference(ctx, part, receipt.command, runAuthority)
				}
			case workflowChildReferenceKind:
				store, ok := runs.(*RunsRepo)
				if ok && store.families.children != "" && store.families.workflows != nil && store.session == r.session &&
					store.families.workflows.references.table == r.references.table {
					return store.families.recoverChildReference(ctx, part, receipt)
				}
			}
			return errWorkflowDeletePending
		}); err != nil {
			return err
		}
		drained, err = r.references.drained(ctx, part, frozen)
		if err == nil && !drained {
			return errWorkflowDeletePending
		}
		return err
	}); err != nil {
		if errors.Is(err, errWorkflowChildInUse) {
			return r.abortWorkflowDeletion(ctx, ticket)
		}
		return record, err
	}
	active, err := runs.ActiveWorkflowRunCount(ctx, ticket.id)
	if err != nil {
		return record, err
	}
	if active == 0 {
		bound, err := issues.OpenWorkflowIssueIDs(ctx, ticket.id)
		if err != nil {
			return record, err
		}
		if len(bound) == 0 {
			return r.advanceWorkflowDeletion(ctx, ticket, workflowDeleteCommitted)
		}
	}
	return r.abortWorkflowDeletion(ctx, ticket)
}

func (r *WorkflowsRepo) abortWorkflowDeletion(ctx context.Context, ticket workflowDeletionTicket) (workflowDeletionRecord, error) {
	aborting, err := r.advanceWorkflowDeletion(ctx, ticket, workflowDeleteAborting)
	if err != nil || aborting.terminal() {
		return aborting, err
	}
	return r.reopenWorkflowReferences(ctx, ticket)
}

func walkWorkflowReferenceShards(ctx context.Context, ticket workflowDeletionTicket,
	visit func(context.Context, workflowReferencePartition) error,
) error {
	group, work := errgroup.WithContext(ctx)
	group.SetLimit(workflowReadWorkers)
	for shard := range workflowReferenceShards {
		if work.Err() != nil {
			break
		}
		group.Go(func() error {
			return visit(work, workflowReferencePartition{workflow: ticket.id, generation: ticket.generation, shard: shard})
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

func (ticket workflowDeletionTicket) frozenHead() workflowReferenceHead {
	return workflowReferenceHead{epoch: ticket.openEpoch + 1, closed: true, op: ticket.operation}
}

func (f workflowReferenceFence) freezeWorkflowShard(ctx context.Context, ticket workflowDeletionTicket,
	part workflowReferencePartition,
) error {
	observed, err := f.head(ctx, part)
	if errors.Is(err, gocql.ErrNotFound) && ticket.openEpoch == 0 {
		if err := f.initialize(ctx, part); err != nil {
			return err
		}
		observed, err = f.head(ctx, part)
	}
	if err != nil {
		return err
	}
	if observed == ticket.frozenHead() {
		return nil
	}
	if observed.closed || observed.epoch != ticket.openEpoch {
		return errWorkflowDeleteStale
	}
	_, err = f.transition(ctx, part, observed, ticket.operation)
	return err
}

func (r *WorkflowsRepo) reopenWorkflowReferences(ctx context.Context, ticket workflowDeletionTicket) (workflowDeletionRecord, error) {
	frozen := ticket.frozenHead()
	reopened := workflowReferenceHead{epoch: ticket.openEpoch + 2, op: ticket.operation}
	err := walkWorkflowReferenceShards(ctx, ticket, func(ctx context.Context, part workflowReferencePartition) error {
		observed, err := r.references.head(ctx, part)
		if err != nil {
			return err
		}
		if observed == reopened {
			return nil
		}
		if observed != frozen {
			return errWorkflowDeleteStale
		}
		_, err = r.references.transition(ctx, part, frozen, ticket.operation)
		return err
	})
	if err != nil {
		return workflowDeletionRecord{}, err
	}
	return r.advanceWorkflowDeletion(ctx, ticket, workflowDeleteAborted)
}
