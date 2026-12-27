// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func (c *FixedAdmissionCoordinator) ProjectAutoAvailable() bool {
	return c != nil && c.runs.projectAutoQueue != ""
}

func (c *FixedAdmissionCoordinator) submitProjectAuto(ctx context.Context, run domain.Run, dispatch runstore.Dispatch) (domain.Run, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if !c.ProjectAutoAvailable() || !unplacedProjectAutoRun(run) {
		return domain.Run{}, false, runstore.ErrRunDispatchRequired
	}
	id, err := RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey)
	if err != nil || run.ID != "" && run.ID != id {
		return domain.Run{}, false, runstore.ErrRunDispatchRequired
	}
	run.ID = id
	if run.ExecutionContext.RunID == "" {
		run.ExecutionContext.RunID = id
	}
	if run.ExecutionContext.TraceID == "" {
		run.ExecutionContext.TraceID = id
	}
	if err := c.runs.ValidateNativeSubmission(ctx, run); err != nil {
		return domain.Run{}, false, err
	}
	if err := c.projectAutoWriter(ctx, run); err != nil {
		return domain.Run{}, false, err
	}
	return c.runs.createProjectAutoRun(ctx, run, dispatch)
}

// ReconcileProjectAuto recovers and retires persisted placements, including
// machines that disappeared from all of the project's current shares. It does
// not pick a target independently of the Runner's merged FIFO comparison.
func (c *FixedAdmissionCoordinator) ReconcileProjectAuto(ctx context.Context, cursor *ProjectAutoCursor) error {
	if !c.ProjectAutoAvailable() {
		return nil
	}
	stmt := "SELECT queued_ns,run_id,project_id,dispatch_key FROM " + c.runs.projectAutoQueue +
		" WHERE scope=? AND bucket=? AND (queued_ns,run_id)>(?,?) LIMIT ?"
	rows := c.runs.query(ctx, stmt, projectAutoGlobalScope, cursor.bucket, cursor.queuedNS, cursor.runID, projectAutoPageSize).
		Consistency(gocql.LocalQuorum).Iter()
	var entries []projectAutoCandidate
	var candidate projectAutoCandidate
	for rows.Scan(&candidate.queuedNS, &candidate.runID, &candidate.projectID, &candidate.dispatchKey) {
		entries = append(entries, candidate)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	var problems error
	for _, candidate := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if candidate.bucket(projectAutoGlobalScope) != cursor.bucket {
			return ErrFixedRunAdmissionConflict
		}
		command, found, err := c.runs.readProjectAutoCandidate(ctx, candidate)
		if found && err == nil {
			err = c.recoverProjectAutoPlacement(ctx, command)
		}
		if !errors.Is(err, ErrFixedRunAdmissionConflict) && !errors.Is(err, ErrFixedAdmissionConflict) {
			problems = errors.Join(problems, err)
		}
		cursor.queuedNS, cursor.runID = candidate.queuedNS, candidate.runID
	}
	if len(entries) < projectAutoPageSize {
		*cursor = ProjectAutoCursor{bucket: (cursor.bucket + 1) % projectAutoBuckets}
	}
	return problems
}

func (c *FixedAdmissionCoordinator) recoverProjectAutoPlacement(ctx context.Context, command runCommand) error {
	e := command.fixedAdmission
	if e.RunnerID == "" {
		err := c.projectAutoWriter(ctx, command.run)
		if errors.Is(err, runstore.ErrRunDispatchForbidden) {
			return c.runs.denyProjectAuto(ctx, command.run.ID, e.Auto.Epoch)
		}
		return err
	}
	if e.Auto.Retiring {
		return c.retireProjectAutoPlacement(ctx, command)
	}
	_, _, err := c.projectAutoRunnerAuthority(ctx, command.run, e.Auto.SessionGeneration)
	if projectAutoEligibility(err) {
		return c.retireProjectAutoPlacement(ctx, command)
	}
	return err
}

func (c *FixedAdmissionCoordinator) advanceProjectAutoPlacement(ctx context.Context, command runCommand) error {
	e, run := command.fixedAdmission, command.run
	if e == nil || e.Auto == nil || e.RunnerID == "" || fixedRunEverStarted(run) || domain.TerminalRunStatus(run.Status) {
		return ErrFixedRunAdmissionConflict
	}
	if e.Auto.Retiring {
		return c.retireProjectAutoPlacement(ctx, command)
	}
	limit, _, err := c.projectAutoRunnerAuthority(ctx, run, e.Auto.SessionGeneration)
	if projectAutoEligibility(err) {
		return c.retireProjectAutoPlacement(ctx, command)
	}
	if err != nil {
		return err
	}
	if e.Held != nil {
		return c.queue.AckPending(ctx, *e.Held)
	}
	queued, held, err := c.reserveProjectAuto(ctx, run, e.Auto.Epoch, limit)
	if errors.Is(err, ErrFixedAdmissionAtCapacity) || errors.Is(err, ErrFixedAdmissionNotHead) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, err := c.runs.AttachFixedRunTicket(ctx, queued); err != nil {
		return err
	}
	if _, err := c.runs.ConfirmFixedRunHeld(ctx, held); err != nil {
		return err
	}
	return c.queue.AckPending(ctx, held)
}

func (c *FixedAdmissionCoordinator) retireProjectAutoPlacement(ctx context.Context, command runCommand) error {
	e, run := command.fixedAdmission, command.run
	if !e.Auto.Retiring {
		if err := c.runs.beginProjectAutoRetirement(ctx, run.ID, e.RunnerID, e.Auto.Epoch); err != nil {
			return err
		}
	}
	_, err := c.finishProjectAutoPlacement(ctx, command)
	return err
}

func (c *FixedAdmissionCoordinator) finishProjectAutoPlacement(ctx context.Context, command runCommand) (domain.Run, error) {
	e, run := command.fixedAdmission, command.run
	proof, err := c.queue.fenceProjectAuto(ctx, e.RunnerID, run.ID, e.Auto.Epoch)
	if err != nil {
		return domain.Run{}, err
	}
	return c.runs.finishProjectAutoRetirement(ctx, run.ID, e.RunnerID, e.Auto.Epoch, proof)
}

func (c *FixedAdmissionCoordinator) cancelProjectAuto(ctx context.Context, id string) (domain.Run, error) {
	run, err := c.runs.requestProjectAutoCancellation(ctx, id)
	if err != nil || domain.TerminalRunStatus(run.Status) {
		return run, err
	}
	command, found, err := c.runs.readFixedRunCommand(ctx, id)
	if err != nil {
		return domain.Run{}, err
	}
	if !found || command.fixedAdmission.Auto == nil || !command.fixedAdmission.Auto.Cancelled {
		return domain.Run{}, ErrFixedRunAdmissionConflict
	}
	if command.run.Status == "cancelled" {
		return command.run, nil
	}
	if !command.fixedAdmission.Auto.Retiring {
		return domain.Run{}, ErrFixedRunAdmissionConflict
	}
	return c.finishProjectAutoPlacement(ctx, command)
}
