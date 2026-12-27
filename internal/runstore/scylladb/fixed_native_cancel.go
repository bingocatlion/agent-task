// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"errors"

	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

// CanCancel is advisory. The actual mutation repeats scope and lifecycle
// checks on the same version it uses to arbitrate with Start and completion.
func (c *FixedAdmissionCoordinator) CanCancel(ctx context.Context, runID string) (bool, error) {
	cmd, found, err := c.runs.readFixedRunCommand(ctx, runID)
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		return c.canCancelRunFamily(ctx, runID)
	}
	if err != nil || !found {
		return false, err
	}
	if !fixedRunEverStarted(cmd.run) {
		return c.canCancelUnstarted(ctx, runID, cmd)
	}
	if cmd.run.CancelRequested || !c.canCancelNative(cmd) {
		return false, nil
	}
	return c.supportsNativeCancellation(ctx, cmd)
}

func (c *FixedAdmissionCoordinator) canCancelNative(cmd runCommand) bool {
	run := cmd.run
	if !c.runs.nativeCleanup || cmd.state != commandActive || cmd.projectID == "" || run.IsWorkspace() || run.ExecutionContext.ParentRunID != "" ||
		run.PauseRequested || cmd.fixedAdmission == nil || cmd.fixedAdmission.Settled != nil || cmd.workspaceCleanup != nil ||
		cmd.workerClaim == nil || cmd.workerClaim.State != FixedWorkerClaimGranted || ValidateFixedNativeWorkflow(run) != nil {
		return false
	}
	if run.Status == "waiting" {
		return cmd.nativeApproval != nil && cmd.nativeApproval.Decision == nil && (cmd.nativeCheckpoint == nil || !cmd.nativeCheckpoint.inFlight())
	}
	if !eligibleFixedWorkerLease(cmd) {
		return false
	}
	if cmd.nativeScript == nil {
		return true
	}
	task, err := cmd.nativeScript.task(run.ID)
	return err == nil && task.Invocation != nil && task.Invocation.RequireWorkspaceIdentity && cmd.nativeScript.Result == nil
}

// Detached gates already have a bound Runner completion. Active scripts
// need a daemon that also reports workspace identity on interruption.
func (c *FixedAdmissionCoordinator) supportsNativeCancellation(ctx context.Context, cmd runCommand) (bool, error) {
	if cmd.run.Status == "waiting" {
		return true, nil
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	row, err := c.runners.readRunner(ctx, cmd.fixedAdmission.RunnerID, true)
	if errors.Is(err, runnerstore.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return row.authorizedSession(row.hash) && row.runner().SupportsBoundScriptCancellation(), nil
}

func (c *FixedAdmissionCoordinator) CancelForProject(ctx context.Context, runID, projectID string) error {
	if projectID == "" {
		return runstore.ErrRunDispatchForbidden
	}
	cmd, found, err := c.runs.readFixedRunCommand(ctx, runID)
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		return c.cancelRunFamilyForProject(ctx, runID, projectID)
	}
	if err != nil {
		return err
	}
	if !found {
		return runstore.ErrRunDispatchNotFound
	}
	if !fixedRunEverStarted(cmd.run) {
		return c.CancelUnstartedForProject(ctx, runID, projectID)
	}
	_, err = c.runs.mutateRunContext(ctx, runID, false, func(current runCommand) (runMutation, error) {
		run := current.run
		if current.projectID != projectID || run.ID != runID || run.IsWorkspace() || run.ExecutionContext.ParentRunID != "" {
			return runMutation{}, runstore.ErrRunDispatchForbidden
		}
		if current.fixedAdmission != nil && run.Status == "cancelled" {
			return runMutation{run: run, unchanged: true}, nil
		}
		if !c.canCancelNative(current) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if run.CancelRequested {
			return runMutation{run: run, unchanged: true}, nil
		}
		supported, err := c.supportsNativeCancellation(ctx, current)
		if err != nil {
			return runMutation{}, err
		}
		if !supported {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if gate := current.nativeApproval; gate != nil {
			node := run.Nodes[gate.NodeID]
			node.Status, node.FinishedAt = "cancelled", laterTime(node.StartedAt, current.serverNow)
			run.Status = "cancelled"
			appendFixedNativeApprovalEvent(&run, *gate, node.FinishedAt, "gate.cancelled", "已取消等待审批的运行")
			return runMutation{run: run}, nil
		}
		current.run.CancelRequested = true
		return fixedRunAdmissionEvent(current, *current.fixedAdmission, current.workerClaim.Ticket, "run.cancel_requested", "已请求取消运行"), nil
	})
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		return c.cancelRunFamilyForProject(ctx, runID, projectID)
	}
	return err
}

// Fence delayed publication even when the original Worker died before its
// INSERT. The preparing row is never eligible for a claim. Its immutable
// identity and input must match before we signal the exact task.
func (r *RunnerTasksRepo) cancelNativeTask(ctx context.Context, cmd runCommand, row scyllaTaskRow) error {
	intent := cmd.nativeScript
	if row.version == 0 {
		if intent.StartedAttempt != 0 {
			return ErrFixedNativeScriptConflict
		}
		op, err := gocql.RandomUUID()
		if err != nil {
			return err
		}
		_, err = r.stageTask(ctx, scyllaTaskRow{id: intent.TaskID, runner: intent.RunnerID, run: cmd.run.ID, node: intent.NodeID, provider: "terminal",
			status: taskPreparing, maxAttempts: fixedNativeScriptAttempt, created: intent.PreparedMS, updated: cmd.serverNow.UnixMilli(), version: 1, operation: op, input: intent.Input})
		if err != nil {
			return err
		}
		row, err = r.readTask(ctx, intent.TaskID, true)
		if err != nil {
			return err
		}
	}
	if row.run != cmd.run.ID || row.runner != intent.RunnerID || row.node != intent.NodeID || row.id != intent.TaskID ||
		row.maxAttempts != fixedNativeScriptAttempt || !bytes.Equal(row.input, intent.Input) {
		return ErrFixedNativeScriptConflict
	}
	_, err := r.cancelTask(ctx, row.id, row.runner)
	return err
}

// A versioned terminal zero-attempt task is the only proof that no Runner
// ever received this dispatch. Rework always retains the earlier workspace.
func cancelledWithoutWorkspace(cmd runCommand) bool {
	s := cmd.nativeScript
	return cmd.run.Status == "cancelled" && fixedRunDrained(cmd) && cmd.workspaceCleanup == nil &&
		s != nil && len(s.Reworks) == 0 && len(s.Prior) == 0 && s.StartedAttempt == 0 && s.Result != nil &&
		s.Result.RunnerAttempt == 0 && !s.Result.RunnerLeaseExpired && s.Result.EventCursor == 0
}

func noWorkspaceRelease(ticket FixedAdmissionTicket) gocql.UUID {
	return admissionOperation(ticket.RunID, ticket.Epoch, "cancel-never-leased")
}

func (c *FixedAdmissionCoordinator) ReleaseNeverLeasedCancellation(ctx context.Context, runID string) (bool, error) {
	cmd, err := c.runs.readNativeCleanupCommand(ctx, runID)
	if err != nil || !cancelledWithoutWorkspace(cmd) {
		return false, err
	}
	held := *cmd.fixedAdmission.Held
	ticket, err := c.queue.Release(ctx, held, noWorkspaceRelease(held))
	if err != nil {
		return false, err
	}
	_, _, err = c.applyFixedAdmissionTicket(ctx, ticket)
	return err == nil, err
}
