// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"time"

	"agentflow/internal/domain"
)

// PrepareNativeWorkspaceCleanup publishes one deterministic cleanup task after
// the terminal run has proved that the exact Runner attempt finished.
func (c *FixedAdmissionCoordinator) PrepareNativeWorkspaceCleanup(ctx context.Context, runID string,
	tasks *RunnerTasksRepo,
) (domain.RunnerTask, error) {
	cleanup, err := c.runs.prepareNativeCleanup(ctx, runID, tasks)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	task := cleanup.runnerTask()
	if cleanup.Receipt != nil {
		return task, nil
	}
	if err := ctx.Err(); err != nil {
		return domain.RunnerTask{}, err
	}
	if err := tasks.PutRunnerTask(task); err != nil {
		return domain.RunnerTask{}, err
	}
	return task, nil
}

// ConfirmNativeWorkspaceCleanup records authorization to release the original
// held ticket. It does not mutate the Runner-partition counter.
func (c *FixedAdmissionCoordinator) ConfirmNativeWorkspaceCleanup(ctx context.Context, runID string,
	tasks *RunnerTasksRepo,
) (FixedAdmissionTicket, error) {
	cleanup, err := c.runs.confirmNativeCleanup(ctx, runID, tasks)
	if err != nil {
		return FixedAdmissionTicket{}, err
	}
	return cleanup.Held, nil
}

// ReleaseNativeWorkspaceTicket applies the preauthorized release in the Runner
// partition. An unacknowledged decision remains discoverable by PromoteRunner.
func (c *FixedAdmissionCoordinator) ReleaseNativeWorkspaceTicket(ctx context.Context, runID string) (FixedAdmissionTicket, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, err := c.runs.readNativeCleanupCommand(ctx, runID)
	if err != nil {
		return FixedAdmissionTicket{}, err
	}
	cleanup := command.workspaceCleanup
	if cleanup == nil || cleanup.Receipt == nil {
		return FixedAdmissionTicket{}, ErrFixedAdmissionCleanupRequired
	}
	return c.queue.Release(ctx, cleanup.Held, cleanup.Receipt.ReleaseOperation)
}

// ReleaseNativeWorkspaceReservation reconciles the exact release into the
// original run and acknowledges the queue receipt. Any Worker may replay it.
func (c *FixedAdmissionCoordinator) ReleaseNativeWorkspaceReservation(ctx context.Context, runID string) (domain.Run, error) {
	released, err := c.ReleaseNativeWorkspaceTicket(ctx, runID)
	if err != nil {
		return domain.Run{}, err
	}
	run, _, err := c.applyFixedAdmissionTicket(ctx, released)
	return run, err
}

func (r *RunsRepo) settleNativeCleanupRelease(ctx context.Context, ticket FixedAdmissionTicket) (domain.Run, error) {
	return r.changeFixedRun(ctx, ticket, func(command runCommand, evidence fixedRunAdmissionEvidence) (runMutation, error) {
		if cancelledWithoutWorkspace(command) && ticket.OperationID == noWorkspaceRelease(*evidence.Held) {
			if evidence.Settled != nil && *evidence.Settled == ticket {
				return runMutation{run: command.run, unchanged: true}, nil
			}
			if evidence.Settled != nil {
				return runMutation{}, ErrFixedRunAdmissionConflict
			}
			evidence.Settled = &ticket
			if !validSettledRunTicket(evidence, command.run) {
				return runMutation{}, ErrFixedRunAdmissionConflict
			}
			command.run.AdmissionState = FixedAdmissionReleased
			return fixedRunAdmissionEvent(command, evidence, ticket, "run.admission_released", "脚本未被领取，已释放运行名额"), nil
		}
		cleanup := command.workspaceCleanup
		if cleanup == nil || !cleanup.authorizesReleased(ticket) || !fixedRunDrained(command) {
			return runMutation{}, ErrFixedAdmissionCleanupRequired
		}
		if evidence.Settled != nil {
			if *evidence.Settled != ticket {
				return runMutation{}, ErrFixedRunAdmissionConflict
			}
			return runMutation{run: command.run, unchanged: true}, nil
		}
		evidence.Settled = &ticket
		if !validSettledRunTicket(evidence, command.run) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		command.run.AdmissionState = FixedAdmissionReleased
		command.run.WorkspaceCleanedAt = time.UnixMilli(cleanup.Receipt.CompletedMS).UTC()
		return fixedRunAdmissionEvent(command, evidence, ticket, "run.admission_released", "原执行机器已清理工作区并释放运行名额"), nil
	})
}
