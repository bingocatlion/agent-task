// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"math"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

// Project order is kept in the original run's QueueEnteredAt. Each Runner
// offer gets a new epoch, even when the next eligible machine is the same one.
type projectAutoPlacement struct {
	Epoch             int64 `json:"epoch"`
	SessionGeneration int64 `json:"sessionGeneration,omitempty"`
	Retiring          bool  `json:"retiring,omitempty"`
	Denied            bool  `json:"denied,omitempty"`
	Cancelled         bool  `json:"cancelled,omitempty"`
}

func unplacedProjectAutoRun(run domain.Run) bool {
	ec := run.ExecutionContext
	return ec.ExecutionPool == domain.ExecutionPoolProjectAuto && ec.ExecutionRunnerID == "" && ec.ExecutionMode == "" &&
		!ec.ExecutionPinned && ec.RunnerWorkspaceLayout == "" && ec.ParentRunID == "" && ec.ParentNodeID == "" &&
		ec.WorkspaceRunID == "" && ec.IssueID == "" && ec.TaskID == "" && ec.SharedScheduleID == "" && ec.ScheduleJobID == "" &&
		ec.KnowledgeRefs == nil && !ec.IsEvolutionReplay()
}

func withProjectAutoRunner(run domain.Run, runnerID string) domain.Run {
	run.ExecutionContext.ExecutionRunnerID = runnerID
	run.ExecutionContext.ExecutionMode = domain.ExecutionModeRunner
	run.ExecutionContext.ExecutionPinned = true
	run.ExecutionContext.RunnerWorkspaceLayout = domain.RunnerWorkspaceLayoutShared
	return run
}

func clearProjectAutoRunner(run domain.Run) domain.Run {
	run.ExecutionContext.ExecutionRunnerID, run.ExecutionContext.ExecutionMode = "", ""
	run.ExecutionContext.ExecutionPinned = false
	run.ExecutionContext.RunnerWorkspaceLayout = ""
	return run
}

func validateProjectAutoPlacement(e fixedRunAdmissionEvidence, command runCommand, graph bool) error {
	placement, run := e.Auto, command.run
	if placement.Epoch < 0 || graph && run.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto {
		return ErrFixedRunAdmissionConflict
	}
	if e.RunnerID == "" {
		status := "queued"
		if placement.Denied {
			status = "failed"
		}
		if placement.Cancelled {
			status = "cancelled"
		}
		if placement.SessionGeneration != 0 || placement.Retiring || e.Queued != nil || e.Held != nil || e.Settled != nil || run.Generation != 0 ||
			placement.Denied && placement.Cancelled || run.Status != status ||
			graph && !unplacedProjectAutoRun(run) {
			return ErrFixedRunAdmissionConflict
		}
		return nil
	}
	if !validRunnerID(e.RunnerID) || placement.Epoch <= 0 || placement.SessionGeneration <= 0 || placement.Denied ||
		graph && (run.ExecutionContext.ExecutionRunnerID != e.RunnerID || !run.ExecutionContext.ExecutionPinned ||
			run.ExecutionContext.ExecutionMode != domain.ExecutionModeRunner || run.ExecutionContext.RunnerWorkspaceLayout != domain.RunnerWorkspaceLayoutShared) {
		return ErrFixedRunAdmissionConflict
	}
	if placement.Retiring && (run.Generation != 0 || run.Status != "queued" && run.Status != "running" || e.Settled != nil) {
		return ErrFixedRunAdmissionConflict
	}
	if placement.Cancelled && !placement.Retiring && (run.Status != "cancelled" || run.Generation != 0 ||
		e.Settled == nil || e.Settled.State != FixedAdmissionReleased) {
		return ErrFixedRunAdmissionConflict
	}
	return nil
}

func (r *RunsRepo) createProjectAutoRun(ctx context.Context, run domain.Run, dispatch runstore.Dispatch) (domain.Run, bool, error) {
	if r.projectAutoQueue == "" || !unplacedProjectAutoRun(run) || run.Status != "queued" ||
		strings.TrimSpace(dispatch.Fingerprint) != dispatch.Fingerprint || dispatch.Fingerprint == "" || len(dispatch.Fingerprint) > 191 {
		return domain.Run{}, false, runstore.ErrRunDispatchRequired
	}
	command, created, err := r.reserveCommand(ctx, dispatch, &run, &fixedRunAdmissionEvidence{Auto: &projectAutoPlacement{}})
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		stored, err := r.replayFamilyDispatch(ctx, dispatch, "")
		if err == nil && stored.ExecutionContext.ExecutionPool != domain.ExecutionPoolProjectAuto {
			err = runstore.ErrRunDispatchConflict
		}
		return stored, false, err
	}
	if err != nil {
		return domain.Run{}, false, err
	}
	stored, err := command.resolve(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err == nil && (command.fixedAdmission == nil || command.fixedAdmission.Auto == nil) {
		err = runstore.ErrRunDispatchConflict
	}
	return stored, created && err == nil, err
}

func projectAutoEvent(command runCommand, evidence fixedRunAdmissionEvidence, kind, message string) runMutation {
	op := admissionOperation(command.run.ID, evidence.Auto.Epoch, kind)
	return fixedRunAdmissionEvent(command, evidence, FixedAdmissionTicket{OperationID: op}, kind, message)
}

func (r *RunsRepo) placeProjectAuto(ctx context.Context, id string, epoch int64, runnerID string, session int64) error {
	_, err := r.mutateRunContext(ctx, id, false, func(command runCommand) (runMutation, error) {
		e := command.fixedAdmission
		if e == nil || e.Auto == nil || e.RunnerID != "" || e.Auto.Epoch != epoch || command.run.Status != "queued" ||
			epoch == math.MaxInt64 || !validRunnerID(runnerID) || session <= 0 || fixedRunEverStarted(command.run) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		command.run = withProjectAutoRunner(command.run, runnerID)
		return projectAutoEvent(command, fixedRunAdmissionEvidence{RunnerID: runnerID,
			Auto: &projectAutoPlacement{Epoch: epoch + 1, SessionGeneration: session}}, "run.project_auto_placed", "已选择项目共享执行机器"), nil
	})
	return err
}

func (r *RunsRepo) beginProjectAutoRetirement(ctx context.Context, id, runnerID string, epoch int64) error {
	_, err := r.mutateRunContext(ctx, id, false, func(command runCommand) (runMutation, error) {
		e := command.fixedAdmission
		if e == nil || e.Auto == nil || e.Auto.Epoch != epoch || e.RunnerID != runnerID {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		return markProjectAutoRetiring(command, *e, false)
	})
	return err
}

func (r *RunsRepo) requestProjectAutoCancellation(ctx context.Context, id string) (domain.Run, error) {
	return r.mutateRunContext(ctx, id, false, func(command runCommand) (runMutation, error) {
		e := command.fixedAdmission
		if e == nil || e.Auto == nil || fixedRunEverStarted(command.run) || !fixedRunDrained(command) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if domain.TerminalRunStatus(command.run.Status) {
			return runMutation{run: command.run, unchanged: true}, nil
		}
		if e.RunnerID != "" {
			return markProjectAutoRetiring(command, *e, true)
		}
		command.run.Status, command.run.AdmissionState = "cancelled", "unstarted"
		return projectAutoEvent(command, fixedRunAdmissionEvidence{Auto: &projectAutoPlacement{Epoch: e.Auto.Epoch, Cancelled: true}},
			"run.cancelled", "项目自动分配运行已在执行前取消"), nil
	})
}

func markProjectAutoRetiring(command runCommand, evidence fixedRunAdmissionEvidence, cancel bool) (runMutation, error) {
	run := command.run
	if fixedRunEverStarted(run) || !fixedRunDrained(command) || evidence.Settled != nil || run.Status != "queued" && run.Status != "running" {
		return runMutation{}, ErrFixedRunAdmissionConflict
	}
	if evidence.Auto.Retiring && (!cancel || evidence.Auto.Cancelled) {
		return runMutation{run: run, unchanged: true}, nil
	}
	placement := *evidence.Auto
	placement.Retiring, placement.Cancelled = true, cancel
	evidence.Auto = &placement
	kind, message := "run.project_auto_retiring", "正在撤回原执行机器的调度位置"
	if cancel {
		kind, message = "run.project_auto_cancelling", "正在取消项目自动分配运行"
	}
	mutation := projectAutoEvent(command, evidence, kind, message)
	if command.workerClaim != nil && command.workerClaim.State == FixedWorkerClaimPrepared {
		aborted := *command.workerClaim
		aborted.State = FixedWorkerClaimAborted
		mutation.workerClaim = &aborted
	}
	return mutation, nil
}

func (r *RunsRepo) finishProjectAutoRetirement(ctx context.Context, id, runnerID string, epoch int64,
	proof projectAutoRetirementReceipt,
) (domain.Run, error) {
	return r.mutateRunContext(ctx, id, false, func(command runCommand) (runMutation, error) {
		e, run := command.fixedAdmission, command.run
		if e == nil || e.Auto == nil || e.Auto.Epoch != epoch || fixedRunEverStarted(run) || !fixedRunDrained(command) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if !e.Auto.Retiring && (e.RunnerID == "" || e.RunnerID == runnerID && e.Settled != nil && *e.Settled == proof.released) {
			return runMutation{run: run, unchanged: true}, nil
		}
		if !e.Auto.Retiring || e.RunnerID != runnerID || !proof.matches(run.ID, *e) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		if e.Auto.Cancelled && proof.released.State == FixedAdmissionReleased {
			// Preserve the exact placement and release, even if the first
			// Worker stopped before adopting the queued or held receipt.
			placement := *e.Auto
			placement.Retiring = false
			command.run.Status, command.run.AdmissionState = "cancelled", FixedAdmissionReleased
			return projectAutoEvent(command, fixedRunAdmissionEvidence{RunnerID: runnerID, Auto: &placement,
				Queued: &proof.queued, Held: &proof.held, Settled: &proof.released},
				"run.cancelled", "项目自动分配运行已在执行前取消"), nil
		}
		command.run = clearProjectAutoRunner(run)
		evidence := fixedRunAdmissionEvidence{Auto: &projectAutoPlacement{Epoch: epoch, Cancelled: e.Auto.Cancelled}}
		if e.Auto.Cancelled {
			command.run.Status, command.run.AdmissionState = "cancelled", "unstarted"
			return projectAutoEvent(command, evidence, "run.cancelled", "项目自动分配运行已在执行前取消"), nil
		}
		command.run.Status, command.run.AdmissionState = "queued", FixedAdmissionQueued
		return projectAutoEvent(command, evidence, "run.project_auto_requeued", "原执行机器已失效，按原顺序重新排队"), nil
	})
}

func (r *RunsRepo) denyProjectAuto(ctx context.Context, id string, epoch int64) error {
	_, err := r.mutateRunContext(ctx, id, false, func(command runCommand) (runMutation, error) {
		e := command.fixedAdmission
		if e == nil || e.Auto == nil || e.Auto.Epoch != epoch || e.RunnerID != "" || command.run.Status != "queued" || fixedRunEverStarted(command.run) {
			return runMutation{}, ErrFixedRunAdmissionConflict
		}
		command.run.Status, command.run.AdmissionState = "failed", "unstarted"
		return projectAutoEvent(command, fixedRunAdmissionEvidence{Auto: &projectAutoPlacement{Epoch: epoch, Denied: true}},
			"run.project_auto_denied", "项目写入权限已失效"), nil
	})
	return err
}
