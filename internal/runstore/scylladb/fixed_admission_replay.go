// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

// ReplayFixedDispatch completes an interrupted submission before acknowledging
// a POST retry. A read by dispatch key can still observe the canonical run
// while the original queue ticket is being committed.
func (c *FixedAdmissionCoordinator) ReplayFixedDispatch(ctx context.Context, dispatch runstore.Dispatch) (domain.Run, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, err := c.runs.readDispatchCommand(ctx, dispatch.ProjectID, dispatch.DispatchKey)
	if errors.Is(err, ErrRunFamilyOwnsExecution) {
		return c.runs.replayFamilyDispatch(ctx, dispatch, "")
	}
	if err != nil {
		return domain.Run{}, err
	}
	run, err := command.resolve(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil || command.fixedAdmission == nil || command.fixedAdmission.Auto != nil || command.fixedAdmission.Queued != nil {
		return run, err
	}
	ticket, err := c.enqueueFixedRun(ctx, run)
	if err != nil {
		return domain.Run{}, err
	}
	if ticket.State == FixedAdmissionQueued {
		return c.attachFixedTicket(ctx, ticket)
	}
	run, _, err = c.applyFixedAdmissionTicket(ctx, ticket)
	return run, err
}
