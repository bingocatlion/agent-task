// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

func (c *FixedAdmissionCoordinator) enqueueSubmittedRun(ctx context.Context, run domain.Run, created bool) (FixedAdmissionTicket, error) {
	if !created {
		return c.enqueueFixedRun(ctx, run)
	}
	// The batch returns the immutable initial queue receipt. Attaching it is
	// idempotent even if recovery already attached or advanced the same run.
	return c.coalescer.enqueue(ctx, run.ExecutionContext.ExecutionRunnerID,
		fixedAdmissionEnqueueEntry{runID: run.ID, op: admissionOperation(run.ID, 0, "enqueue")})
}

func (c *FixedAdmissionCoordinator) enqueueFixedRun(ctx context.Context, run domain.Run) (FixedAdmissionTicket, error) {
	if err := c.runs.requireIssueDispatchPublication(ctx, run); err != nil {
		return FixedAdmissionTicket{}, err
	}
	runnerID := run.ExecutionContext.ExecutionRunnerID
	if _, err := c.queue.Enqueue(ctx, runnerID, run.ID, admissionOperation(run.ID, 0, "enqueue")); err != nil {
		return FixedAdmissionTicket{}, err
	}
	ticket, found, err := c.queue.ReadTicket(ctx, runnerID, run.ID)
	if err == nil && !found {
		err = ErrFixedAdmissionConflict
	}
	return ticket, err
}

// A crash after the run commits and before Enqueue leaves a Runner-scoped
// candidate. The list checks that the canonical run is still awaiting its
// ticket. The queue assigns its durable order when Enqueue eventually commits.
func (c *FixedAdmissionCoordinator) recoverPreparedRuns(ctx context.Context, runnerID string) error {
	return c.recoverPreparedRunsInScope(ctx, runnerID, promoteAllFixed, "")
}

func (c *FixedAdmissionCoordinator) recoverPreparedRunsInScope(ctx context.Context, runnerID string, scope fixedPromotionScope, pinnedRunID string) error {
	if !validRunnerID(runnerID) {
		return ErrFixedAdmissionConflict
	}
	partitions := addRunIndexPartitions(nil, runIndexFixedSubmitPrefix+runnerID, runIndexProjectShards)
	runs, err := c.runs.listRunIndex(ctx, partitions, 0)
	if err != nil {
		return err
	}
	for _, run := range slices.Backward(runs) {
		if pinnedRunID != "" && run.ID != pinnedRunID {
			break
		}
		if scope == promoteBoundedNative {
			// The submission index returns headers, not the frozen workflow.
			command, err := c.readBoundedAdmission(ctx, runnerID, run.ID)
			if unsupportedNativeAdmission(err) {
				// Do not enqueue younger submissions ahead of this one.
				break
			}
			if err != nil {
				return err
			}
			if queued := command.fixedAdmission.Queued; queued != nil {
				// The authoritative command already accepted this exact ticket.
				// Only its idempotent submission-index deletion remains.
				if err := c.deleteFixedSubmissionIndex(ctx, command.run, queued.RunnerID); err != nil {
					return err
				}
				continue
			}
			run = command.run
		}
		ticket, err := c.enqueueFixedRun(ctx, run)
		if errors.Is(err, errIssueDispatchProjectionPending) {
			continue
		}
		if err != nil {
			return err
		}
		if ticket.State == FixedAdmissionQueued {
			if _, err := c.attachFixedTicket(ctx, ticket); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *FixedAdmissionCoordinator) attachFixedTicket(ctx context.Context, ticket FixedAdmissionTicket) (domain.Run, error) {
	return c.attachFixedTicketAfterSubmit(ctx, ticket, nil)
}

func (c *FixedAdmissionCoordinator) attachFixedTicketAfterSubmit(ctx context.Context, ticket FixedAdmissionTicket, acknowledgedInsert *runCommand) (domain.Run, error) {
	if c.runs.packedAdmission && acknowledgedFixedRunAttachment(ticket, acknowledgedInsert) {
		return c.attachAndRetirePackedSubmission(ctx, ticket, acknowledgedInsert)
	}
	run, err := c.runs.attachFixedRunTicket(ctx, ticket, acknowledgedInsert)
	if err != nil {
		return run, err
	}
	return run, c.deleteFixedSubmissionIndex(ctx, run, ticket.RunnerID)
}

// The durable Q1 is already in the Runner FIFO. A peer can attach it from
// the queue head after a crash, so the pre-enqueue recovery index can be
// retired while this submitter attempts the guarded Run attachment.
func (c *FixedAdmissionCoordinator) attachAndRetirePackedSubmission(ctx context.Context, ticket FixedAdmissionTicket, command *runCommand) (domain.Run, error) {
	cleanupCtx, cancelCleanup := context.WithCancel(ctx)
	defer cancelCleanup()
	cleaned := make(chan error, 1)
	go func() {
		cleaned <- c.deleteFixedSubmissionIndex(cleanupCtx, command.run, ticket.RunnerID)
	}()
	run, attachErr := c.runs.attachFixedRunTicket(ctx, ticket, command)
	if attachErr != nil {
		cancelCleanup()
	}
	cleanupErr := <-cleaned
	if attachErr != nil {
		return run, attachErr
	}
	return run, cleanupErr
}

func (c *FixedAdmissionCoordinator) deleteFixedSubmissionIndex(ctx context.Context, run domain.Run, runnerID string) error {
	address, err := commandAddress(run.ID)
	if err != nil {
		return err
	}
	shard, valid := runIndexShard(address, runIndexProjectShards)
	ns, dated := runCreatedAtNS(run)
	if !valid || !dated {
		return ErrFixedAdmissionConflict
	}
	stmt := "DELETE FROM " + c.runs.index + " WHERE scope=? AND shard=? AND month=? AND created_at_ns=? AND command_id=?"
	return c.runs.query(ctx, stmt, runIndexFixedSubmitPrefix+runnerID, shard, runIndexMonth(ns), ns, address).
		Consistency(gocql.LocalQuorum).Idempotent(true).Exec()
}
