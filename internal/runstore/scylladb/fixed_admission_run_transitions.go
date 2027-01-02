// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"strings"
	"time"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

// AttachFixedRunTicket records the exact persisted queue offer for the marked
// run. Merely possessing a queue ticket does not authorize a worker claim.
func (r *RunsRepo) AttachFixedRunTicket(ctx context.Context, ticket FixedAdmissionTicket) (domain.Run, error) {
	return r.attachFixedRunTicket(ctx, ticket, nil)
}

func (r *RunsRepo) attachFixedRunTicket(ctx context.Context, ticket FixedAdmissionTicket, acknowledgedInsert *runCommand) (domain.Run, error) {
	if !r.fixedAdmission || !verifyRunTicket(ticket, FixedAdmissionQueued) || ticket.Version != 1 {
		return domain.Run{}, ErrFixedRunAdmissionConflict
	}
	plan := fixedRunTicketPlan(ticket, func(command runCommand, evidence fixedRunAdmissionEvidence) (runMutation, error) {
		if evidence.Queued != nil {
			if *evidence.Queued == ticket {
				return runMutation{run: command.run, unchanged: true}, nil
			}
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if command.run.Status != "queued" || fixedRunEverStarted(command.run) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		evidence.Queued = &ticket
		return fixedRunAdmissionEvent(command, evidence, ticket, "run.queue_ticket", "执行机器队列已接收派发票据"), nil
	})
	var firstRead func(context.Context) (runCommand, bool)
	if acknowledgedFixedRunAttachment(ticket, acknowledgedInsert) {
		firstRead = func(ctx context.Context) (runCommand, bool) {
			return r.readAcknowledgedAttachClock(ctx, *acknowledgedInsert)
		}
	}
	return r.mutateRunContextWithFirstRead(ctx, ticket.RunID, false, plan, firstRead)
}

func acknowledgedFixedRunAttachment(ticket FixedAdmissionTicket, command *runCommand) bool {
	return verifyRunTicket(ticket, FixedAdmissionQueued) && ticket.Version == 1 && ticket.Epoch == 1 &&
		command != nil && command.version == 1 && command.state == commandActive && command.operation != (gocql.UUID{}) &&
		command.run.ID == ticket.RunID && command.fixedAdmission != nil && command.fixedAdmission.RunnerID == ticket.RunnerID &&
		command.fixedAdmission.Auto == nil && command.fixedAdmission.Queued == nil &&
		ticket.OperationID == admissionOperation(ticket.RunID, 0, "enqueue")
}

func (r *RunsRepo) readAcknowledgedAttachClock(ctx context.Context, command runCommand) (runCommand, bool) {
	var state string
	var version, millis int64
	var operation gocql.UUID
	query := "SELECT command_state,command_version,operation_id,toUnixTimestamp(now()) FROM " + r.table + " WHERE command_id = ?"
	err := r.query(ctx, query, command.address).Consistency(gocql.LocalQuorum).Scan(&state, &version, &operation, &millis)
	if err != nil || millis <= 0 || state != command.state || version != command.version || operation != command.operation {
		return runCommand{}, false
	}
	// Q1 has already returned. This read supplies the database clock but
	// cannot authorize a mutation. The LWT must match the original INSERT.
	command.serverNow = time.UnixMilli(millis).UTC()
	return command, true
}

// ConfirmFixedRunHeld records the exact held successor without retargeting the
// original run. A late reservation cannot reopen an already cancelled run.
func (r *RunsRepo) ConfirmFixedRunHeld(ctx context.Context, ticket FixedAdmissionTicket) (domain.Run, error) {
	if !verifyRunTicket(ticket, FixedAdmissionHeld) {
		return domain.Run{}, ErrFixedRunAdmissionConflict
	}
	return r.changeFixedRun(ctx, ticket, func(command runCommand, evidence fixedRunAdmissionEvidence) (runMutation, error) {
		run := command.run
		if domain.TerminalRunStatus(run.Status) || run.CancelRequested || run.PauseRequested || evidence.Settled != nil {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if evidence.Held != nil {
			if *evidence.Held == ticket {
				return runMutation{run: run, unchanged: true}, nil
			}
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if run.Status != "queued" || fixedRunEverStarted(run) || !fixedRunMatchesHeld(evidence, ticket) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		evidence.Held = &ticket
		command.run.Status, command.run.AdmissionState = "running", FixedAdmissionHeld
		return fixedRunAdmissionEvent(command, evidence, ticket, "run.admitted", "已取得执行机器的运行名额"), nil
	})
}

// CancelUnstartedFixedRun arbitrates cancellation on the run row before the
// coordinator removes the Runner ticket. It accepts the attached queued
// ticket or its held successor when Runner reservation raced cancellation.
func (r *RunsRepo) CancelUnstartedFixedRun(ctx context.Context, ticket FixedAdmissionTicket, reason string) (domain.Run, error) {
	queued := verifyRunTicket(ticket, FixedAdmissionQueued)
	if !queued && !verifyRunTicket(ticket, FixedAdmissionHeld) {
		return domain.Run{}, ErrFixedRunAdmissionConflict
	}
	return r.changeFixedRun(ctx, ticket, func(command runCommand, evidence fixedRunAdmissionEvidence) (runMutation, error) {
		run := command.run
		if evidence.Queued == nil || queued && *evidence.Queued != ticket || !queued && !fixedRunMatchesHeld(evidence, ticket) ||
			fixedRunEverStarted(run) || !fixedRunDrained(command) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if run.Status == "cancelled" {
			return runMutation{run: run, unchanged: true}, nil
		}
		if evidence.Settled != nil || run.Status != "queued" && run.Status != "running" {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		command.run.Status, command.run.CancelRequested, command.run.PauseRequested = "cancelled", false, false
		message := fixedRunMessage(reason, "运行在执行前已取消")
		mutation := fixedRunAdmissionEvent(command, evidence, *evidence.Queued, "run.cancelled", message)
		if command.workerClaim != nil && command.workerClaim.State == FixedWorkerClaimPrepared {
			claim := *command.workerClaim
			claim.State = FixedWorkerClaimAborted
			mutation.workerClaim = &claim
		}
		return mutation, nil
	})
}

// FixedRunReleaseReadiness reports the current run fence for a persisted held
// ticket. The caller must verify the Runner-side receipt and, when required,
// the exact corresponding workspace cleanup proof before releasing the slot.
func (r *RunsRepo) FixedRunReleaseReadiness(ctx context.Context, ticket FixedAdmissionTicket) (FixedRunReleaseReadiness, error) {
	if !verifyRunTicket(ticket, FixedAdmissionHeld) {
		return FixedRunReleaseReadiness{}, ErrFixedRunAdmissionConflict
	}
	command, found, err := r.readFixedRunCommand(ctx, ticket.RunID)
	if err != nil {
		return FixedRunReleaseReadiness{}, err
	}
	if !found || !fixedRunMatchesHeld(*command.fixedAdmission, ticket) {
		return FixedRunReleaseReadiness{}, ErrFixedRunAdmissionConflict
	}
	run := command.run
	return FixedRunReleaseReadiness{
		Ready:           command.fixedAdmission.Settled == nil && domain.TerminalRunStatus(run.Status) && fixedRunDrained(command),
		RequiresCleanup: fixedRunEverStarted(run),
		RunID:           run.ID, Revision: run.Revision, Generation: run.Generation,
	}, nil
}

// SettleFixedRunAdmission accepts a terminal receipt already verified against
// the Runner partition. A released receipt is accepted only when the run row
// independently proves terminal state without an active lease or node.
func (r *RunsRepo) SettleFixedRunAdmission(ctx context.Context, ticket FixedAdmissionTicket, reason string) (domain.Run, error) {
	if !verifyRunTicket(ticket, FixedAdmissionRejected) && !verifyRunTicket(ticket, FixedAdmissionReleased) {
		return domain.Run{}, ErrFixedRunAdmissionConflict
	}
	return r.changeFixedRun(ctx, ticket, func(command runCommand, evidence fixedRunAdmissionEvidence) (runMutation, error) {
		if evidence.Settled != nil {
			if *evidence.Settled == ticket {
				return runMutation{run: command.run, unchanged: true}, nil
			}
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if evidence.Queued == nil || !fixedRunDrained(command) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if ticket.State == FixedAdmissionReleased && fixedRunEverStarted(command.run) {
			return runMutation{}, ErrFixedAdmissionCleanupRequired
		}
		evidence.Settled = &ticket
		if ticket.State == FixedAdmissionRejected && command.run.Status == "queued" && !fixedRunEverStarted(command.run) {
			command.run.Status = "failed"
		}
		if !validSettledRunTicket(evidence, command.run) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		command.run.CancelRequested, command.run.PauseRequested = false, false
		kind, message := "run.admission_rejected", fixedRunMessage(reason, "执行机器拒绝排队票据")
		command.run.AdmissionState = "unstarted"
		if ticket.State == FixedAdmissionReleased {
			command.run.AdmissionState = FixedAdmissionReleased
			kind, message = "run.admission_released", fixedRunMessage(reason, "执行机器的运行名额已释放")
		}
		return fixedRunAdmissionEvent(command, evidence, ticket, kind, message), nil
	})
}

func (r *RunsRepo) changeFixedRun(ctx context.Context, ticket FixedAdmissionTicket,
	change func(runCommand, fixedRunAdmissionEvidence) (runMutation, error),
) (domain.Run, error) {
	if !r.fixedAdmission {
		return domain.Run{}, ErrFixedRunAdmissionConflict
	}
	return r.mutateRunContext(ctx, ticket.RunID, false, fixedRunTicketPlan(ticket, change))
}

func fixedRunTicketPlan(ticket FixedAdmissionTicket, change func(runCommand, fixedRunAdmissionEvidence) (runMutation, error)) func(runCommand) (runMutation, error) {
	return func(command runCommand) (runMutation, error) {
		if command.fixedAdmission == nil || command.fixedAdmission.RunnerID != ticket.RunnerID ||
			command.run.ExecutionContext.ExecutionRunnerID != ticket.RunnerID ||
			command.fixedAdmission.Auto != nil && (command.fixedAdmission.Auto.Retiring || command.fixedAdmission.Auto.Epoch != ticket.Epoch) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		return change(command, *command.fixedAdmission)
	}
}

func fixedRunMatchesHeld(evidence fixedRunAdmissionEvidence, ticket FixedAdmissionTicket) bool {
	if evidence.Held != nil {
		return *evidence.Held == ticket
	}
	return evidence.Queued != nil && relatedRunTicket(*evidence.Queued, ticket, 1)
}

func fixedRunDrained(command runCommand) bool {
	return !command.run.LeaseUntil.After(command.serverNow) && !command.run.HasActiveNode()
}

func fixedRunEverStarted(run domain.Run) bool {
	if run.Generation != 0 || run.OwnerInstanceID != "" || run.WorkspaceHost != "" || run.WorkspaceRoot != "" || run.SandboxID != "" {
		return true
	}
	for _, node := range run.Nodes {
		if node != nil && (node.Attempt != 0 || !node.StartedAt.IsZero() || node.Status != "pending" && node.Status != "cancelled") {
			return true
		}
	}
	return false
}

func fixedRunAdmissionEvent(command runCommand, evidence fixedRunAdmissionEvidence, ticket FixedAdmissionTicket, kind, message string) runMutation {
	run := command.run
	run.Revision++
	run.UpdatedAt = laterTime(run.UpdatedAt, command.serverNow)
	run.Events = append(run.Events, domain.RunEvent{ID: "admission:" + kind + ":" + ticket.OperationID.String(),
		RunID: run.ID, Type: kind, Message: message, Timestamp: run.UpdatedAt})
	return runMutation{run: run, fixedAdmission: &evidence}
}

func fixedRunMessage(reason, fallback string) string {
	reason = strings.Join(strings.Fields(reason), " ")
	if reason == "" {
		return fallback
	}
	runes := []rune(reason)
	if len(runes) > 256 {
		return string(runes[:256])
	}
	return reason
}
