// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"time"

	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

// FixedWorkerLeaseFence addresses the current worker generation under the
// immutable first grant for a reserved run.
type FixedWorkerLeaseFence struct {
	FirstClaim WorkerClaimGuard
	WorkerID   string
	Generation int
}

type FixedWorkerLease struct {
	Fence       FixedWorkerLeaseFence
	Ticket      FixedAdmissionTicket
	Until       time.Time
	Live        bool
	TakeoverID  gocql.UUID
	SurrenderID gocql.UUID
}

// ErrFixedWorkerLeaseChanged allows a caller to refresh a live deadline
// before issuing a distinct renewal request.
var ErrFixedWorkerLeaseChanged = errors.New("ScyllaDB fixed Worker lease deadline changed")

func validateFixedWorkerLeaseEvidence(command runCommand) error {
	takeover, surrendered := command.workerTakeoverID != (gocql.UUID{}), command.workerSurrenderID != (gocql.UUID{})
	if command.workerClaim == nil || command.workerClaim.State != FixedWorkerClaimGranted {
		if takeover || surrendered {
			return errFixedWorkerClaimCorrupt
		}
		return nil
	}
	if takeover != (command.run.Generation > 1) || surrendered && command.run.OwnerInstanceID != "" {
		return errFixedWorkerClaimCorrupt
	}
	return nil
}

func (r *RunsRepo) loadFixedWorkerLeaseCommand(ctx context.Context, first WorkerClaimGuard, graph bool) (runCommand, error) {
	if !r.fixedWorkerLeases || !validWorkerClaimGuard(first) {
		return runCommand{}, runstore.ErrRunLeaseLost
	}
	command, err := r.loadWorkerClaimCommand(ctx, first.RunID, graph)
	if err != nil {
		return runCommand{}, err
	}
	claim := command.workerClaim
	if claim == nil || claim.Guard != first || claim.State != FixedWorkerClaimGranted {
		return runCommand{}, runstore.ErrRunLeaseLost
	}
	return command, nil
}

func eligibleFixedWorkerLease(command runCommand) bool {
	claim := command.workerClaim
	admission := command.fixedAdmission
	return command.state == commandActive && command.run.Status == "running" &&
		claim != nil && claim.State == FixedWorkerClaimGranted &&
		admission != nil && admission.Held != nil && *admission.Held == claim.Ticket && admission.Settled == nil
}

func validateFixedWorkerLeaseCommand(command runCommand, fence FixedWorkerLeaseFence) error {
	if !eligibleFixedWorkerLease(command) || command.workerClaim.Guard != fence.FirstClaim ||
		!runLease(command.run).HeldBy(fence.WorkerID, fence.Generation, command.serverNow) {
		return runstore.ErrRunLeaseLost
	}
	return nil
}

func fixedWorkerLeaseDecision(command runCommand) FixedWorkerLease {
	current := runLease(command.run)
	return FixedWorkerLease{
		Fence:  FixedWorkerLeaseFence{FirstClaim: command.workerClaim.Guard, WorkerID: current.Owner, Generation: current.Generation},
		Ticket: command.workerClaim.Ticket, Until: current.Until,
		Live:       eligibleFixedWorkerLease(command) && current.HeldBy(current.Owner, current.Generation, command.serverNow),
		TakeoverID: command.workerTakeoverID, SurrenderID: command.workerSurrenderID,
	}
}

// ReadFixedWorkerLease returns the current scalar lease independently of the
// first grant's stored Worker and deadline.
func (r *RunsRepo) ReadFixedWorkerLease(ctx context.Context, first WorkerClaimGuard) (FixedWorkerLease, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, err := r.loadFixedWorkerLeaseCommand(ctx, first, false)
	if errors.Is(err, runstore.ErrRunLeaseLost) || errors.Is(err, runstore.ErrRunDispatchNotFound) {
		return FixedWorkerLease{}, false, nil
	}
	if err != nil {
		return FixedWorkerLease{}, false, err
	}
	return fixedWorkerLeaseDecision(command), true, nil
}

func (r *RunsRepo) ValidateCurrentFixedWorkerLease(ctx context.Context, fence FixedWorkerLeaseFence) (FixedWorkerLease, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, err := r.loadFixedWorkerLeaseCommand(ctx, fence.FirstClaim, false)
	if err != nil {
		return FixedWorkerLease{}, err
	}
	if err := validateFixedWorkerLeaseCommand(command, fence); err != nil {
		return FixedWorkerLease{}, err
	}
	return fixedWorkerLeaseDecision(command), nil
}

func validFixedWorkerLeaseOperation(first WorkerClaimGuard, operation gocql.UUID) bool {
	return operation != (gocql.UUID{}) && operation != first.OperationID
}

// RenewFixedWorkerLease extends exactly the deadline last read by the Worker.
// After a later write removes the exact acknowledgement, the caller can read
// its current authority before attempting a distinct renewal.
func (r *RunsRepo) RenewFixedWorkerLease(ctx context.Context, fence FixedWorkerLeaseFence, expectedUntil time.Time,
	ttl time.Duration, operation gocql.UUID,
) (FixedWorkerLease, error) {
	if !validFixedWorkerLeaseOperation(fence.FirstClaim, operation) || expectedUntil.IsZero() || ttl < time.Millisecond {
		return FixedWorkerLease{}, runstore.ErrRunLeaseLost
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range workerClaimCASAttempts {
		command, err := r.loadFixedWorkerLeaseCommand(ctx, fence.FirstClaim, false)
		if err != nil {
			return FixedWorkerLease{}, err
		}
		if err := validateFixedWorkerLeaseCommand(command, fence); err != nil {
			return FixedWorkerLease{}, err
		}
		current := runLease(command.run)
		if operation == command.workerTakeoverID {
			return FixedWorkerLease{}, ErrFixedWorkerLeaseChanged
		}
		if operation == command.operation && current.Until.After(expectedUntil) {
			return fixedWorkerLeaseDecision(command), nil
		}
		if !current.Until.Equal(expectedUntil) {
			return FixedWorkerLease{}, ErrFixedWorkerLeaseChanged
		}

		next := current
		next.Until = command.serverNow.Add(ttl).Truncate(time.Millisecond)
		if !next.Until.After(current.Until) {
			// Advance the deadline by one storage tick when the requested
			// lifetime is shorter. This consumes the exact expected deadline
			// without shortening it or leaving a replayable no-op.
			next.Until = current.Until.Add(time.Millisecond)
		}
		applied, err := r.applyFixedWorkerLease(ctx, command, next, operation, fixedWorkerLeaseRenew, liveLease)
		if err != nil {
			receipt, err := r.confirmFixedWorkerLease(ctx, fence.FirstClaim, fence.Generation, func(observed runCommand) bool {
				return observed.operation == operation && observed.run.OwnerInstanceID == fence.WorkerID && observed.run.LeaseUntil.Equal(next.Until)
			}, err)
			if err != nil {
				return FixedWorkerLease{}, err
			}
			if !receipt.Live {
				return FixedWorkerLease{}, runstore.ErrRunLeaseLost
			}
			return receipt, nil
		}
		if applied {
			return r.ValidateCurrentFixedWorkerLease(ctx, fence)
		}
	}
	return FixedWorkerLease{}, ErrFixedWorkerLeaseChanged
}

// The digest binds a surrender replay to its former owner even after the owner
// column is cleared. The client replays with the original operation and fence.
func fixedSurrenderReceipt(fence FixedWorkerLeaseFence, operation gocql.UUID) gocql.UUID {
	framed := []byte("mantis-scylla-fixed-worker-surrender-v1\x00")
	framed = append(framed, fence.FirstClaim.RunID...)
	framed = append(framed, fence.FirstClaim.OperationID[:]...)
	framed = binary.BigEndian.AppendUint64(framed, uint64(fence.FirstClaim.Epoch))
	framed = binary.BigEndian.AppendUint64(framed, uint64(fence.Generation))
	framed = append(framed, operation[:]...)
	framed = append(framed, fence.WorkerID...)
	digest := sha256.Sum256(framed)
	var receipt gocql.UUID
	copy(receipt[:], digest[:len(receipt)])
	receipt[6] = receipt[6]&0x0f | 0x80
	receipt[8] = receipt[8]&0x3f | 0x80
	return receipt
}

func (r *RunsRepo) SurrenderFixedWorkerLease(ctx context.Context, fence FixedWorkerLeaseFence, operation gocql.UUID) (FixedWorkerLease, error) {
	if !validFixedWorkerLeaseOperation(fence.FirstClaim, operation) || !validWorkerClaimOwner(fence.WorkerID) || fence.Generation < 1 {
		return FixedWorkerLease{}, runstore.ErrRunLeaseLost
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	receipt := fixedSurrenderReceipt(fence, operation)
	for range workerClaimCASAttempts {
		command, err := r.loadFixedWorkerLeaseCommand(ctx, fence.FirstClaim, false)
		if err != nil {
			return FixedWorkerLease{}, err
		}
		current := runLease(command.run)
		if current.Generation == fence.Generation && command.workerSurrenderID == receipt {
			return fixedWorkerLeaseDecision(command), nil
		}
		if err := validateFixedWorkerLeaseCommand(command, fence); err != nil {
			return FixedWorkerLease{}, err
		}
		next := runstore.Lease{Generation: fence.Generation}
		applied, err := r.applyFixedWorkerLease(ctx, command, next, receipt, fixedWorkerLeaseSurrender, liveLease)
		if err != nil {
			return r.confirmFixedWorkerLease(ctx, fence.FirstClaim, fence.Generation, func(observed runCommand) bool {
				return observed.workerSurrenderID == receipt
			}, err)
		}
		if applied {
			assignLease(&command.run, next)
			command.workerSurrenderID = receipt
			return fixedWorkerLeaseDecision(command), nil
		}
	}
	return FixedWorkerLease{}, ErrFixedWorkerLeaseChanged
}

// TakeoverFixedWorkerLease admits exactly one successor of the named
// generation. The first grant, reserved slot and graph are unchanged.
func (r *RunsRepo) TakeoverFixedWorkerLease(ctx context.Context, first WorkerClaimGuard, expectedGeneration int,
	workerID string, ttl time.Duration, operation gocql.UUID,
) (FixedWorkerLease, error) {
	if !validFixedWorkerLeaseOperation(first, operation) || expectedGeneration < 1 || expectedGeneration == math.MaxInt ||
		!validWorkerClaimOwner(workerID) || ttl < time.Millisecond {
		return FixedWorkerLease{}, runstore.ErrRunLeaseLost
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	target := FixedWorkerLeaseFence{FirstClaim: first, WorkerID: workerID, Generation: expectedGeneration + 1}
	for range workerClaimCASAttempts {
		command, err := r.loadFixedWorkerLeaseCommand(ctx, first, false)
		if err != nil {
			return FixedWorkerLease{}, err
		}
		if command.run.Generation == target.Generation && command.workerTakeoverID == operation {
			if err := validateFixedWorkerLeaseCommand(command, target); err != nil {
				return FixedWorkerLease{}, err
			}
			return fixedWorkerLeaseDecision(command), nil
		}
		if !eligibleFixedWorkerLease(command) || command.run.Generation != expectedGeneration || command.workerTakeoverID == operation {
			return FixedWorkerLease{}, runstore.ErrRunLeaseLost
		}
		current := runLease(command.run)
		precondition := expiredLease
		if current.Owner == "" {
			if command.workerSurrenderID == (gocql.UUID{}) {
				return FixedWorkerLease{}, runstore.ErrRunLeaseLost
			}
			precondition = noLeaseCondition
		} else if current.Until.After(command.serverNow) {
			return FixedWorkerLease{}, runstore.ErrRunLeaseHeld
		}

		next := runstore.Lease{Owner: workerID, Generation: target.Generation, Until: command.serverNow.Add(ttl).Truncate(time.Millisecond)}
		applied, err := r.applyFixedWorkerLease(ctx, command, next, operation, fixedWorkerLeaseTakeover, precondition)
		if err != nil {
			receipt, err := r.confirmFixedWorkerLease(ctx, first, target.Generation, func(observed runCommand) bool {
				return observed.workerTakeoverID == operation
			}, err)
			if err != nil {
				return FixedWorkerLease{}, err
			}
			if !receipt.Live || receipt.Fence != target {
				return FixedWorkerLease{}, runstore.ErrRunLeaseLost
			}
			return receipt, nil
		}
		if applied {
			return r.ValidateCurrentFixedWorkerLease(ctx, target)
		}
	}
	return FixedWorkerLease{}, ErrFixedWorkerLeaseChanged
}

type fixedWorkerLeaseMutation int

const (
	fixedWorkerLeaseRenew fixedWorkerLeaseMutation = iota
	fixedWorkerLeaseSurrender
	fixedWorkerLeaseTakeover
)

func (r *RunsRepo) applyFixedWorkerLease(ctx context.Context, command runCommand, next runstore.Lease, operation gocql.UUID,
	mutation fixedWorkerLeaseMutation, condition leaseCondition,
) (bool, error) {
	if command.version == math.MaxInt64 {
		return false, ErrFixedWorkerLeaseChanged
	}
	fields := "command_version = ?, operation_id = ?, lease_until_ms = ?"
	args := []any{command.version + 1, operation, deadlineMillis(next.Until)}
	switch mutation {
	case fixedWorkerLeaseSurrender:
		fields += ", lease_owner = ?, worker_surrender_id = ?"
		args = append(args, next.Owner, operation)
	case fixedWorkerLeaseTakeover:
		fields += ", lease_owner = ?, lease_generation = ?, worker_takeover_id = ?, worker_surrender_id = null"
		args = append(args, next.Owner, int64(next.Generation), operation)
	}
	where := " WHERE command_id = ? IF command_version = ? AND lease_owner = ? AND lease_generation = ?" + string(condition)
	args = append(args, command.address, command.version, command.run.OwnerInstanceID, int64(command.run.Generation))
	if mutation == fixedWorkerLeaseTakeover && condition == noLeaseCondition {
		where += " AND worker_surrender_id = ? AND lease_until_ms = 0"
		args = append(args, command.workerSurrenderID)
	}
	return r.cas(ctx, "UPDATE "+r.table+" SET "+fields+where, args...)
}

func (r *RunsRepo) confirmFixedWorkerLease(ctx context.Context, first WorkerClaimGuard, generation int,
	proves func(runCommand) bool, cause error,
) (FixedWorkerLease, error) {
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	observed, err := r.loadFixedWorkerLeaseCommand(check, first, false)
	if err == nil && observed.run.Generation == generation && proves(observed) {
		return fixedWorkerLeaseDecision(observed), nil
	}
	return FixedWorkerLease{}, errors.Join(ErrRunCommitUnknown, cause)
}
