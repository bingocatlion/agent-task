// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
)

// FixedWorkerClaims binds the three authorities for a first execution lease.
// Its caller still has to validate the lease before submitting runtime work.
type FixedWorkerClaims struct {
	admission *FixedAdmissionCoordinator
	guards    *WorkerClaimGuards
}

func OpenFixedWorkerClaims(admission *FixedAdmissionCoordinator) (*FixedWorkerClaims, error) {
	if admission == nil || !admission.queue.heldIndex || !admission.runs.workerClaims {
		return nil, errors.New("fixed Worker claims require the v10 execution catalog")
	}
	guards, err := OpenWorkerClaimGuards(admission.runners.projects, admission.runners, admission.runs)
	if err != nil {
		return nil, err
	}
	return &FixedWorkerClaims{admission: admission, guards: guards}, nil
}

func (w *FixedWorkerClaims) ListHeld(ctx context.Context, runnerID string, after int64, limit int) ([]FixedAdmissionTicket, int64, error) {
	return w.admission.queue.ListHeld(ctx, runnerID, after, limit)
}

// Claim commits or replays one exact first-claim operation. A different
// epoch is only eligible after the run authority has durably aborted the old
// one. Temporary unavailability leaves the original Runner ticket intact.
func (w *FixedWorkerClaims) Claim(ctx context.Context, held FixedAdmissionTicket, workerID string,
	guard WorkerClaimGuard, window, ttl time.Duration,
) (FixedWorkerClaim, error) {
	if guard.RunID != held.RunID || !verifyRunTicket(held, FixedAdmissionHeld) {
		return FixedWorkerClaim{}, ErrFixedWorkerClaimConflict
	}
	run, err := w.readHeldRun(ctx, held)
	if err != nil {
		return FixedWorkerClaim{}, err
	}
	runs := w.admission.runs
	claim, err := runs.PrepareFixedWorkerClaim(ctx, held, workerID, guard, window)
	if err != nil {
		return FixedWorkerClaim{}, err
	}
	switch claim.State {
	case FixedWorkerClaimGranted:
		if err := w.clearClaimGuards(ctx, run, guard); err != nil {
			return FixedWorkerClaim{}, err
		}
		return runs.ValidateFixedWorkerLease(ctx, guard, workerID, claim.Generation)
	case FixedWorkerClaimAborted:
		return FixedWorkerClaim{}, errors.Join(ErrFixedWorkerClaimConflict, w.clearClaimGuards(ctx, run, guard))
	case FixedWorkerClaimPrepared:
	default:
		return FixedWorkerClaim{}, ErrFixedWorkerClaimConflict
	}

	claim, err = w.authorizeFirstWorker(ctx, run, guard, ttl)
	cleanupErr := w.clearClaimGuards(ctx, run, guard)
	if err != nil || cleanupErr != nil {
		if run.ExecutionContext.ExecutionPool == domain.ExecutionPoolProjectAuto && projectAutoEligibility(err) && cleanupErr == nil {
			resolve, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
			defer cancel()
			command, found, readErr := runs.readFixedRunCommand(resolve, run.ID)
			cleanupErr = readErr
			if found && readErr == nil && command.fixedAdmission.Held != nil && *command.fixedAdmission.Held == held {
				cleanupErr = w.admission.retireProjectAutoPlacement(resolve, command)
			}
		} else if permanentFixedAdmissionDenial(err) && cleanupErr == nil {
			// Seal a permanently denied, still-unstarted run and free only
			// its own reservation. A grant that won its CAS cannot use the
			// unstarted cancellation or release path.
			resolve, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
			defer cancel()
			_, cleanupErr = w.admission.CancelUnstarted(resolve, run.ID)
		}
		return FixedWorkerClaim{}, errors.Join(err, cleanupErr)
	}
	return runs.ValidateFixedWorkerLease(ctx, guard, workerID, claim.Generation)
}

func (w *FixedWorkerClaims) readHeldRun(ctx context.Context, held FixedAdmissionTicket) (domain.Run, error) {
	ticket, found, err := w.admission.queue.ReadTicket(ctx, held.RunnerID, held.RunID)
	if err != nil {
		return domain.Run{}, err
	}
	if !found || ticket != held {
		return domain.Run{}, ErrFixedAdmissionConflict
	}
	current, found, err := w.admission.runs.ReadFixedRunAdmission(ctx, held.RunID)
	if err != nil {
		return domain.Run{}, err
	}
	if !found || current.State != FixedAdmissionHeld || current.Ticket != held || current.Run.Status != "running" || current.Run.CancelRequested {
		return domain.Run{}, ErrFixedWorkerClaimConflict
	}
	return current.Run, nil
}

func (w *FixedWorkerClaims) authorizeFirstWorker(ctx context.Context, run domain.Run, guard WorkerClaimGuard,
	ttl time.Duration,
) (FixedWorkerClaim, error) {
	execution := run.ExecutionContext
	owner, err := w.guards.RunnerOwner(ctx, execution.ExecutionRunnerID)
	if err != nil {
		return FixedWorkerClaim{}, err
	}
	if err := w.guards.AcquireProject(ctx, guard, execution.ProjectID, execution.ResponsibleUserID, owner); err != nil {
		return FixedWorkerClaim{}, err
	}
	var session int64
	if execution.ExecutionPool == domain.ExecutionPoolProjectAuto {
		command, err := w.admission.runs.loadWorkerClaimCommand(ctx, guard.RunID, true)
		if err != nil {
			return FixedWorkerClaim{}, err
		}
		if command.workerClaim == nil || command.workerClaim.Guard != guard || !eligibleFirstWorkerClaim(command, command.workerClaim.Ticket) ||
			command.fixedAdmission.Auto == nil || command.fixedAdmission.RunnerID != execution.ExecutionRunnerID {
			return FixedWorkerClaim{}, ErrFixedWorkerClaimConflict
		}
		session = command.fixedAdmission.Auto.SessionGeneration
	}
	until, err := w.guards.acquireRunner(ctx, guard, run, owner, session)
	if err != nil {
		return FixedWorkerClaim{}, err
	}
	return w.admission.runs.grantFixedWorkerClaim(ctx, guard, ttl, until)
}

func (w *FixedWorkerClaims) clearClaimGuards(ctx context.Context, run domain.Run, guard WorkerClaimGuard) error {
	confirm, cancel := context.WithTimeout(context.WithoutCancel(ctx), 6*time.Second)
	defer cancel()
	if err := w.admission.runs.ResolveWorkerClaimGuard(confirm, guard); err != nil {
		return err
	}
	return errors.Join(
		w.guards.ReleaseRunner(confirm, guard, run.ExecutionContext.ExecutionRunnerID),
		w.guards.ReleaseProject(confirm, guard, run.ExecutionContext.ProjectID),
	)
}

// Recover archives expired preparations and removes their exact source
// guards. A healthy pending claim and a committed lease remain unchanged.
func (w *FixedWorkerClaims) Recover(ctx context.Context, held FixedAdmissionTicket) (bool, error) {
	if !verifyRunTicket(held, FixedAdmissionHeld) {
		return false, ErrFixedWorkerClaimConflict
	}
	runs := w.admission.runs
	current, found, err := runs.ReadFixedRunAdmission(ctx, held.RunID)
	if err != nil || !found {
		return false, err
	}
	claim, found, err := runs.ReadCurrentFixedWorkerClaim(ctx, held.RunID)
	if err != nil || !found {
		return false, err
	}
	if claim.Ticket != held {
		return false, ErrFixedWorkerClaimConflict
	}
	aborted := false
	if claim.State == FixedWorkerClaimPrepared {
		aborted, err = runs.RecoverExpiredWorkerClaim(ctx, claim.Guard)
		if err != nil || !aborted {
			return aborted, err
		}
	}
	return aborted, w.clearClaimGuards(ctx, current.Run, claim.Guard)
}

func (w *FixedWorkerClaims) ValidateLease(ctx context.Context, guard WorkerClaimGuard, workerID string, generation int) (FixedWorkerClaim, error) {
	return w.admission.runs.ValidateFixedWorkerLease(ctx, guard, workerID, generation)
}
