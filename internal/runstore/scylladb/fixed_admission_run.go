// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

const (
	FixedRunAwaitingTicket = "awaiting-ticket"
	maxFixedRunEvidence    = 4 << 10
)

var ErrFixedRunAdmissionConflict = errors.New("ScyllaDB run does not match the fixed admission receipt")

// FixedRunAdmission is the run partition's observation of the Runner queue.
// Its ticket is the last receipt accepted by this run, not a new Runner grant.
type FixedRunAdmission struct {
	Run      domain.Run
	RunnerID string
	State    string
	Ticket   FixedAdmissionTicket
}

type FixedRunReleaseReadiness struct {
	Ready           bool
	RequiresCleanup bool
	RunID           string
	Revision        int
	Generation      int
}

type fixedRunAdmissionEvidence struct {
	RunnerID string                `json:"runnerId"`
	Auto     *projectAutoPlacement `json:"auto,omitempty"`
	Queued   *FixedAdmissionTicket `json:"queued,omitempty"`
	Held     *FixedAdmissionTicket `json:"held,omitempty"`
	Settled  *FixedAdmissionTicket `json:"settled,omitempty"`
}

func (e fixedRunAdmissionEvidence) last() (string, FixedAdmissionTicket) {
	if e.Auto != nil {
		if e.Auto.Denied || e.Auto.Cancelled && e.RunnerID == "" {
			return FixedAdmissionRejected, FixedAdmissionTicket{}
		}
		if e.Auto.Retiring {
			return FixedRunAwaitingTicket, FixedAdmissionTicket{}
		}
	}
	if e.Settled != nil {
		return e.Settled.State, *e.Settled
	}
	if e.Held != nil {
		return FixedAdmissionHeld, *e.Held
	}
	if e.Queued != nil {
		return FixedAdmissionQueued, *e.Queued
	}
	return FixedRunAwaitingTicket, FixedAdmissionTicket{}
}

func verifyRunTicket(ticket FixedAdmissionTicket, state string) bool {
	return ticket.State == state && validFixedAdmissionTicket(ticket)
}

func relatedRunTicket(queued, next FixedAdmissionTicket, versionDelta int64) bool {
	return queued.RunnerID == next.RunnerID && queued.RunID == next.RunID && queued.Sequence == next.Sequence &&
		queued.Epoch == next.Epoch && next.Version > queued.Version && next.Version-queued.Version == versionDelta &&
		queued.OperationID != next.OperationID
}

func encodeFixedRunAdmission(admission *fixedRunAdmissionEvidence) ([]byte, error) {
	payload, err := json.Marshal(admission)
	if err != nil {
		return nil, err
	}
	if admission == nil || len(payload) > maxFixedRunEvidence {
		return nil, ErrFixedRunAdmissionConflict
	}
	return payload, nil
}

func decodeFixedRunAdmission(payload []byte, command runCommand, withGraph bool) (*fixedRunAdmissionEvidence, error) {
	var evidence fixedRunAdmissionEvidence
	if len(payload) > maxFixedRunEvidence || json.Unmarshal(payload, &evidence) != nil || command.state == commandSealed {
		return nil, ErrFixedRunAdmissionConflict
	}
	run := command.run
	// Header reads of deleted commands carry only the identity and status.
	// The full graph still validates the frozen target against the receipt.
	hasRunProjection := withGraph && (command.state == commandActive || run.ExecutionContext.RunID != "")
	if evidence.Auto != nil {
		if err := validateProjectAutoPlacement(evidence, command, hasRunProjection); err != nil {
			return nil, err
		}
		if evidence.RunnerID == "" || evidence.Auto.Retiring {
			return &evidence, nil
		}
	} else if !validRunnerID(evidence.RunnerID) {
		return nil, ErrFixedRunAdmissionConflict
	}
	if hasRunProjection && run.ExecutionContext.ExecutionRunnerID != evidence.RunnerID {
		return nil, ErrFixedRunAdmissionConflict
	}
	if evidence.Queued == nil {
		if evidence.Held != nil || evidence.Settled != nil || run.Status != "queued" || run.Generation != 0 {
			return nil, ErrFixedRunAdmissionConflict
		}
		return &evidence, nil
	}
	queued := *evidence.Queued
	if !verifyRunTicket(queued, FixedAdmissionQueued) || queued.RunnerID != evidence.RunnerID || queued.RunID != run.ID || queued.Version != 1 {
		return nil, ErrFixedRunAdmissionConflict
	}
	if evidence.Auto == nil && queued.Epoch != 1 || evidence.Auto != nil && queued.Epoch != evidence.Auto.Epoch {
		return nil, ErrFixedRunAdmissionConflict
	}
	if evidence.Held != nil {
		if !verifyRunTicket(*evidence.Held, FixedAdmissionHeld) || !relatedRunTicket(queued, *evidence.Held, 1) || run.Status == "queued" {
			return nil, ErrFixedRunAdmissionConflict
		}
	} else if run.Generation != 0 || evidence.Settled == nil && run.Status != "queued" && run.Status != "cancelled" {
		return nil, ErrFixedRunAdmissionConflict
	}
	if !validSettledRunTicket(evidence, run) {
		return nil, ErrFixedRunAdmissionConflict
	}
	if command.state == commandDeleted && evidence.Settled == nil {
		return nil, ErrFixedRunAdmissionConflict
	}
	return &evidence, nil
}

func validSettledRunTicket(e fixedRunAdmissionEvidence, run domain.Run) bool {
	if e.Settled == nil {
		return true
	}
	ticket := *e.Settled
	switch ticket.State {
	case FixedAdmissionRejected:
		return e.Held == nil && (run.Status == "failed" || run.Status == "cancelled") &&
			verifyRunTicket(ticket, FixedAdmissionRejected) && relatedRunTicket(*e.Queued, ticket, 1)
	case FixedAdmissionReleased:
		if !verifyRunTicket(ticket, FixedAdmissionReleased) || !domain.TerminalRunStatus(run.Status) || ticket.OperationID == e.Queued.OperationID {
			return false
		}
		if e.Held != nil {
			return relatedRunTicket(*e.Held, ticket, 1)
		}
		return run.Status == "cancelled" && relatedRunTicket(*e.Queued, ticket, 2)
	default:
		return false
	}
}

// CreateFixedAdmissionRun marks a newly keyed run for the fixed admission
// coordinator. A pre-v9 or explicitly unmanaged command cannot be adopted
// through this path, even if its original dispatch key and input match.
func (r *RunsRepo) CreateFixedAdmissionRun(ctx context.Context, run domain.Run, dispatch runstore.Dispatch) (domain.Run, bool, error) {
	return r.createFixedAdmissionRun(ctx, run, dispatch, nil)
}

func (r *RunsRepo) createFixedAdmissionRun(ctx context.Context, run domain.Run, dispatch runstore.Dispatch, miss *FixedDispatchMiss) (domain.Run, bool, error) {
	return r.createFixedAdmissionRunForSubmit(ctx, run, dispatch, miss, nil)
}

type fixedAdmissionInsert struct {
	command   runCommand
	reference *runWorkflowReference
}

func (r *RunsRepo) createFixedAdmissionRunForSubmit(ctx context.Context, run domain.Run, dispatch runstore.Dispatch, miss *FixedDispatchMiss,
	acknowledgedInsert *fixedAdmissionInsert,
) (domain.Run, bool, error) {
	if !r.fixedAdmission || !validRunnerID(run.ExecutionContext.ExecutionRunnerID) ||
		strings.TrimSpace(dispatch.Fingerprint) != dispatch.Fingerprint || dispatch.Fingerprint == "" || len(dispatch.Fingerprint) > 191 {
		return domain.Run{}, false, runstore.ErrRunDispatchRequired
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	proposed := &fixedRunAdmissionEvidence{RunnerID: run.ExecutionContext.ExecutionRunnerID}
	ordinary := r.supportsFixedDispatchMiss()
	physicalMiss := miss != nil && miss.runs == r && miss.dispatch == dispatch &&
		(ordinary || r.packedAdmission && miss.packedAbsent)
	if !ordinary && !r.packedAdmission {
		acknowledgedInsert = nil
	}
	command, created, err := r.reserveCommandWithMiss(ctx, dispatch, &run, proposed, physicalMiss, acknowledgedInsert)
	if err != nil {
		return domain.Run{}, false, err
	}
	stored, err := command.resolve(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil {
		return domain.Run{}, false, err
	}
	if command.fixedAdmission == nil || command.fixedAdmission.RunnerID != proposed.RunnerID {
		return domain.Run{}, false, ErrFixedRunAdmissionConflict
	}
	return stored, created, nil
}

// ReadFixedRunAdmission also returns settled evidence retained after soft
// deletion, so recovery can acknowledge the matching Runner receipt.
func (r *RunsRepo) ReadFixedRunAdmission(ctx context.Context, id string) (FixedRunAdmission, bool, error) {
	command, found, err := r.readFixedRunCommand(ctx, id)
	if err != nil || !found {
		return FixedRunAdmission{}, false, err
	}
	state, ticket := command.fixedAdmission.last()
	return FixedRunAdmission{Run: command.run, RunnerID: command.fixedAdmission.RunnerID, State: state, Ticket: ticket}, true, nil
}

func (r *RunsRepo) readFixedRunCommand(ctx context.Context, id string) (runCommand, bool, error) {
	if !r.fixedAdmission {
		return runCommand{}, false, nil
	}
	address, err := commandAddress(id)
	if err != nil {
		return runCommand{}, false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, err := r.readCommand(ctx, address)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) {
		return runCommand{}, false, nil
	}
	if err != nil || command.fixedAdmission == nil {
		return command, false, err
	}
	return command, command.state == commandActive || command.state == commandDeleted && command.fixedAdmission.Settled != nil, nil
}
