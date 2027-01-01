// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

// FixedDispatchMiss records the absence of the exact command row during this
// request's authorized replay lookup. It grants no permission to create a run.
type FixedDispatchMiss struct {
	runs          *RunsRepo
	dispatch      runstore.Dispatch
	openingRunner string
	opening       <-chan fixedAdmissionTargetOpening
	openingHint   *fixedAdmissionTargetOpening
	packedAbsent  bool
}

// PrefetchFixedDispatchRunner overlaps only the opening authority read with
// native dispatch preparation. An exact replay miss is request-local; the
// caller still needs full project, account and closing Runner checks.
func (c *FixedAdmissionCoordinator) PrefetchFixedDispatchRunner(ctx context.Context, miss *FixedDispatchMiss, runnerID string) *FixedDispatchMiss {
	if miss == nil || miss.runs != c.runs || !validRunnerID(runnerID) || ctx.Err() != nil {
		return miss
	}
	prepared := *miss
	prepared.openingRunner = runnerID
	prepared.opening, prepared.openingHint = nil, nil
	if c.runs.packedAdmission {
		if opening, ok := c.submitOpenings.recent(runnerID, time.Now()); ok {
			prepared.openingHint = &opening
			return &prepared
		}
	}
	result := make(chan fixedAdmissionTargetOpening, 1)
	prepared.opening = result
	go func() {
		defer close(result)
		row, err := c.readSubmitTargetRunner(ctx, runnerID, nil, fixedTargetOpeningWaitStage)
		if err == nil && row.state == runnerRegistryActive && row.ownerID > 0 && row.version > 0 {
			result <- fixedTargetOpeningProjection(row)
		}
	}()
	return &prepared
}

// readPackedDispatchAbsence runs during the first closing Runner read. Only
// physical absence may be reused. Existing commands and read failures take
// the ordinary command lookup path after target authorization.
func (r *RunsRepo) readPackedDispatchAbsence(ctx context.Context, address string) <-chan bool {
	checked := make(chan bool, 1)
	go func() {
		ctx, cancel := context.WithTimeout(ctx, commandTimeout)
		defer cancel()
		var stored string
		statement := "SELECT command_id FROM " + r.table + " WHERE command_id = ?"
		err := r.query(ctx, statement, address).Consistency(gocql.LocalSerial).Scan(&stored)
		checked <- errors.Is(err, gocql.ErrNotFound)
	}()
	return checked
}

// ReplayFixedDispatch completes an interrupted submission before acknowledging
// a POST retry. A read by dispatch key can still observe the canonical run
// while the original queue ticket is being committed.
func (c *FixedAdmissionCoordinator) ReplayFixedDispatch(ctx context.Context, dispatch runstore.Dispatch) (domain.Run, error) {
	run, _, err := c.checkFixedDispatchReplay(ctx, dispatch, false)
	return run, err
}

// CheckFixedDispatchReplay checks exact replay and returns a physical miss
// for speculative Runner reads. Command insertion decides independently
// whether the active catalog can skip its own read.
func (c *FixedAdmissionCoordinator) CheckFixedDispatchReplay(ctx context.Context, dispatch runstore.Dispatch) (domain.Run, *FixedDispatchMiss, error) {
	return c.checkFixedDispatchReplay(ctx, dispatch, true)
}

func (c *FixedAdmissionCoordinator) checkFixedDispatchReplay(ctx context.Context, dispatch runstore.Dispatch, acceptMiss bool) (domain.Run, *FixedDispatchMiss, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, err := c.runs.readDispatchCommandWithReplayPolicy(ctx, dispatch.ProjectID, dispatch.DispatchKey, acceptMiss && c.runs.packedAdmission)
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		run, err := c.runs.replayFamilyDispatch(ctx, dispatch, "")
		return run, nil, err
	}
	if err != nil {
		if acceptMiss && c.runs.fixedAdmission && command.address == "" && errors.Is(err, runstore.ErrRunDispatchNotFound) {
			return domain.Run{}, &FixedDispatchMiss{runs: c.runs, dispatch: dispatch}, err
		}
		return domain.Run{}, nil, err
	}
	run, err := command.resolve(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil || command.fixedAdmission == nil || command.fixedAdmission.Auto != nil || command.fixedAdmission.Queued != nil {
		return run, nil, err
	}
	ticket, err := c.enqueueFixedRun(ctx, run)
	if err != nil {
		return domain.Run{}, nil, err
	}
	if ticket.State == FixedAdmissionQueued {
		run, err := c.attachFixedTicket(ctx, ticket)
		return run, nil, err
	}
	run, _, err = c.applyFixedAdmissionTicket(ctx, ticket)
	return run, nil, err
}

func (r *RunsRepo) supportsFixedDispatchMiss() bool {
	return r.fixedAdmission && r.workflowReferences == nil && r.reportRuns == nil && r.families.table == ""
}
