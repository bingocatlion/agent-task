// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"agentflow/internal/domain"
)

type businessReportStandaloneRunRead struct {
	run     domain.Run
	started *businessNativeAttemptRead
	settled *FixedAdmissionTicket
}

func (r *BusinessReportExecutionEvidenceRepo) readStandalone(ctx context.Context, projectID, address string,
	head businessReportRunHead,
) (businessReportStandaloneRunRead, error) {
	var zero businessReportStandaloneRunRead
	native := r.mrs.projects.native
	command, err := native.runs.readCommand(ctx, address)
	if err != nil || command.version != head.result.Version || command.operation != head.operation || command.projectID != projectID ||
		command.run.ID != head.result.RunID || command.run.Status != head.result.Status || command.run.ExecutionContext.IssueID != "" ||
		command.run.ExecutionContext.TaskID != "" || command.run.UsesConversationWorkspace() || !validBusinessNativeTerminalRun(command) {
		return zero, errors.Join(errBusinessReportRunUnproved, err)
	}
	if !fixedRunEverStarted(command.run) {
		return r.readUnstartedStandalone(ctx, command)
	}
	attempt, err := native.readSettledBusinessNativeAttempt(ctx, command)
	if err != nil {
		return zero, errors.Join(errBusinessReportRunUnproved, err)
	}
	required, err := businessNativeMRRequired(command.run)
	if err != nil || required {
		return zero, errors.Join(errBusinessReportRunUnproved, err)
	}
	return businessReportStandaloneRunRead{run: attempt.attempt.Run, started: &attempt}, nil
}

func (r *BusinessReportExecutionEvidenceRepo) readUnstartedStandalone(ctx context.Context,
	command runCommand,
) (businessReportStandaloneRunRead, error) {
	var zero businessReportStandaloneRunRead
	if !businessNativeRunNeverExecuted(command) {
		return zero, errBusinessReportRunUnproved
	}
	native := r.mrs.projects.native
	run, admission := command.run, command.fixedAdmission
	var settled *FixedAdmissionTicket
	switch {
	case admission == nil:
		if run.Status != "cancelled" || run.AdmissionState != "unstarted" {
			return zero, errBusinessReportRunUnproved
		}
	case admission.Settled != nil:
		if err := native.verifyBusinessNativeQueue(ctx, *admission.Settled); err != nil {
			return zero, errors.Join(errBusinessReportRunUnproved, err)
		}
		settled = admission.Settled
	default:
		if admission.Auto == nil || admission.RunnerID != "" || admission.Auto.Retiring ||
			!(admission.Auto.Cancelled || admission.Auto.Denied) || run.AdmissionState != "unstarted" {
			return zero, errBusinessReportRunUnproved
		}
	}
	if _, err := native.readBusinessNativeTasks(ctx, run.ID, nil); err != nil {
		return zero, errors.Join(errBusinessReportRunUnproved, err)
	}
	projected, err := projectBusinessNativeRun(run, command.serverNow)
	if err != nil {
		return zero, errors.Join(errBusinessReportRunUnproved, err)
	}
	return businessReportStandaloneRunRead{run: projected, settled: settled}, nil
}

func businessNativeRunNeverExecuted(command runCommand) bool {
	run := command.run
	return (run.Status == "failed" || run.Status == "cancelled") && !fixedRunEverStarted(run) &&
		run.ArtifactCount == 0 && len(run.Artifacts) == 0 && command.nativeScript == nil &&
		command.nativeApproval == nil && command.workspaceCleanup == nil && command.nativeCheckpoint == nil
}

func (r *BusinessReportExecutionEvidenceRepo) revalidateStandalone(ctx context.Context, before businessReportStandaloneRunRead) error {
	native := r.mrs.projects.native
	if before.started != nil {
		return native.revalidateBusinessNativeAttempt(ctx, *before.started)
	}
	if before.settled != nil {
		if err := native.verifyBusinessNativeQueue(ctx, *before.settled); err != nil {
			return err
		}
	}
	_, err := native.readBusinessNativeTasks(ctx, before.run.ID, nil)
	return err
}
