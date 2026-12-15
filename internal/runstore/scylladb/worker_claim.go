// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	FixedWorkerClaimPrepared = "prepared"
	FixedWorkerClaimGranted  = "granted"
	FixedWorkerClaimAborted  = "aborted"

	maxFixedWorkerClaimWindow = 30 * time.Second
	maxWorkerClaimBytes       = 4 << 10
	workerClaimCASAttempts    = 8
)

var (
	ErrFixedWorkerClaimConflict = errors.New("ScyllaDB fixed Worker claim changed")
	ErrFixedWorkerClaimExpired  = errors.New("ScyllaDB fixed Worker claim expired")
	errFixedWorkerClaimCorrupt  = errors.New("invalid ScyllaDB fixed Worker claim evidence")
)

// WorkerClaimGuard identifies the same prepared claim in the project, Runner,
// and run partitions. Slot epoch and Worker claim epoch are independent.
type WorkerClaimGuard struct {
	RunID       string
	OperationID gocql.UUID
	Epoch       int64
}

type WorkerClaimGuardResolver interface {
	ResolveWorkerClaimGuard(context.Context, WorkerClaimGuard) error
}

// FixedWorkerClaim is a durable decision. Live reflects the authoritative
// lease at the time of the read. A granted receipt alone cannot run work.
type FixedWorkerClaim struct {
	Guard      WorkerClaimGuard
	Ticket     FixedAdmissionTicket
	WorkerID   string
	State      string
	Deadline   time.Time
	LeaseUntil time.Time
	Generation int
	Live       bool
}

type workerClaimEvidence struct {
	Guard        WorkerClaimGuard     `json:"guard"`
	Ticket       FixedAdmissionTicket `json:"ticket"`
	WorkerID     string               `json:"workerId"`
	State        string               `json:"state"`
	DeadlineMS   int64                `json:"deadlineMs"`
	LeaseUntilMS int64                `json:"leaseUntilMs,omitempty"`
}

var _ WorkerClaimGuardResolver = (*RunsRepo)(nil)

func workerClaimRunRepo(session *gocql.Session, keyspace string) *RunsRepo {
	repo := runProjectionRepo(session, keyspace)
	repo.fixedAdmission = true
	repo.workerClaims = true
	return repo
}

func validWorkerClaimGuard(guard WorkerClaimGuard) bool {
	_, err := commandAddress(guard.RunID)
	return err == nil && guard.OperationID != (gocql.UUID{}) && guard.Epoch > 0
}

func validWorkerClaimOwner(owner string) bool {
	return owner != "" && len(owner) <= 191 && strings.TrimSpace(owner) == owner
}

func encodeWorkerClaimEvidence(claim *workerClaimEvidence) ([]byte, error) {
	payload, err := json.Marshal(claim)
	if err != nil || claim == nil || len(payload) > maxWorkerClaimBytes {
		return nil, errFixedWorkerClaimCorrupt
	}
	return payload, nil
}

func decodeWorkerClaimEvidence(payload []byte, until int64, command runCommand) (*workerClaimEvidence, error) {
	var claim workerClaimEvidence
	if len(payload) == 0 || len(payload) > maxWorkerClaimBytes || json.Unmarshal(payload, &claim) != nil ||
		!validWorkerClaimGuard(claim.Guard) || !validWorkerClaimOwner(claim.WorkerID) || claim.DeadlineMS <= 0 ||
		until != claim.DeadlineMS || command.fixedAdmission == nil || claim.Guard.RunID != command.run.ID ||
		!verifyRunTicket(claim.Ticket, FixedAdmissionHeld) || claim.Ticket.RunID != command.run.ID {
		return nil, errFixedWorkerClaimCorrupt
	}
	e := command.fixedAdmission
	current := e.Held != nil && claim.Ticket == *e.Held
	retired := e.Auto != nil && claim.State == FixedWorkerClaimAborted &&
		(claim.Ticket.Epoch < e.Auto.Epoch || claim.Ticket.Epoch == e.Auto.Epoch && e.RunnerID == "")
	if !current && !retired {
		return nil, errFixedWorkerClaimCorrupt
	}
	switch claim.State {
	case FixedWorkerClaimPrepared:
		if claim.LeaseUntilMS != 0 || command.state != commandActive || command.fixedAdmission.Settled != nil ||
			command.run.Status != "running" || command.run.Generation != 0 {
			return nil, errFixedWorkerClaimCorrupt
		}
	case FixedWorkerClaimAborted:
		if claim.LeaseUntilMS != 0 || command.run.Generation != 0 {
			return nil, errFixedWorkerClaimCorrupt
		}
	case FixedWorkerClaimGranted:
		if claim.LeaseUntilMS <= 0 || command.run.Generation < 1 || command.run.Generation == 1 &&
			command.run.OwnerInstanceID != "" && command.run.OwnerInstanceID != claim.WorkerID {
			return nil, errFixedWorkerClaimCorrupt
		}
	default:
		return nil, errFixedWorkerClaimCorrupt
	}
	return &claim, nil
}

func (claim workerClaimEvidence) decision(command runCommand) FixedWorkerClaim {
	result := FixedWorkerClaim{Guard: claim.Guard, Ticket: claim.Ticket, WorkerID: claim.WorkerID,
		State: claim.State, Deadline: time.UnixMilli(claim.DeadlineMS).UTC()}
	if claim.State == FixedWorkerClaimGranted {
		result.Generation = 1
		result.LeaseUntil = time.UnixMilli(claim.LeaseUntilMS).UTC()
		result.Live = command.state == commandActive && activeRunStatus(command.run.Status) &&
			runLease(command.run).HeldBy(claim.WorkerID, result.Generation, command.serverNow)
	}
	return result
}

func (r *RunsRepo) loadWorkerClaimCommand(ctx context.Context, id string, graph bool) (runCommand, error) {
	if !r.workerClaims {
		return runCommand{}, ErrFixedWorkerClaimConflict
	}
	address, err := commandAddress(id)
	if err != nil {
		return runCommand{}, err
	}
	return r.readCommandView(ctx, address, graph)
}

// ReadCurrentFixedWorkerClaim reads the most recent decision independently of
// the graph payload. It preserves the receipt after an unstarted run settles.
func (r *RunsRepo) ReadCurrentFixedWorkerClaim(ctx context.Context, id string) (FixedWorkerClaim, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	command, err := r.loadWorkerClaimCommand(ctx, id, false)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || err == nil && command.workerClaim == nil {
		return FixedWorkerClaim{}, false, nil
	}
	if err != nil {
		return FixedWorkerClaim{}, false, err
	}
	return command.workerClaim.decision(command), true, nil
}

func (r *RunsRepo) ReadFixedWorkerClaim(ctx context.Context, guard WorkerClaimGuard) (FixedWorkerClaim, bool, error) {
	if !validWorkerClaimGuard(guard) {
		return FixedWorkerClaim{}, false, ErrFixedWorkerClaimConflict
	}
	claim, found, err := r.ReadCurrentFixedWorkerClaim(ctx, guard.RunID)
	if err != nil || !found || claim.Guard != guard {
		return FixedWorkerClaim{}, false, err
	}
	return claim, true, nil
}

func eligibleFirstWorkerClaim(command runCommand, ticket FixedAdmissionTicket) bool {
	return command.state == commandActive && command.fixedAdmission != nil && command.fixedAdmission.Settled == nil &&
		(command.fixedAdmission.Auto == nil || !command.fixedAdmission.Auto.Retiring) &&
		command.fixedAdmission.Held != nil && *command.fixedAdmission.Held == ticket &&
		command.run.Status == "running" && command.run.AdmissionState == FixedAdmissionHeld &&
		!command.run.CancelRequested && !command.run.PauseRequested && !fixedRunEverStarted(command.run)
}

// PrepareFixedWorkerClaim creates the next exact claim epoch. Its durable
// record precedes installation of either project or Runner guard.
func (r *RunsRepo) PrepareFixedWorkerClaim(ctx context.Context, ticket FixedAdmissionTicket, workerID string,
	guard WorkerClaimGuard, window time.Duration,
) (FixedWorkerClaim, error) {
	if !verifyRunTicket(ticket, FixedAdmissionHeld) || !validWorkerClaimGuard(guard) || guard.RunID != ticket.RunID ||
		!validWorkerClaimOwner(workerID) || window < time.Millisecond || window > maxFixedWorkerClaimWindow {
		return FixedWorkerClaim{}, ErrFixedWorkerClaimConflict
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range workerClaimCASAttempts {
		command, err := r.loadWorkerClaimCommand(ctx, guard.RunID, true)
		if err != nil {
			return FixedWorkerClaim{}, err
		}
		current := command.workerClaim
		if current != nil && current.Guard == guard {
			if current.WorkerID != workerID || current.Ticket != ticket {
				return FixedWorkerClaim{}, ErrFixedWorkerClaimConflict
			}
			return current.decision(command), nil
		}
		if !eligibleFirstWorkerClaim(command, ticket) ||
			current == nil && guard.Epoch != 1 || current != nil && (current.State != FixedWorkerClaimAborted ||
			current.Guard.Epoch == math.MaxInt64 || guard.Epoch != current.Guard.Epoch+1 || guard.OperationID == current.Guard.OperationID) {
			return FixedWorkerClaim{}, ErrFixedWorkerClaimConflict
		}
		claim := workerClaimEvidence{Guard: guard, Ticket: ticket, WorkerID: workerID, State: FixedWorkerClaimPrepared,
			DeadlineMS: command.serverNow.Add(window).UnixMilli()}
		if applied, err := r.writeWorkerClaim(ctx, command, claim, noLeaseCondition); err != nil {
			return FixedWorkerClaim{}, err
		} else if applied {
			return claim.decision(command), nil
		}
	}
	return FixedWorkerClaim{}, ErrFixedWorkerClaimConflict
}

const (
	liveWorkerClaimWindow    leaseCondition = ` AND worker_claim_until_ms > toUnixTimestamp(now())`
	expiredWorkerClaimWindow leaseCondition = ` AND worker_claim_until_ms <= toUnixTimestamp(now())`
)

// grantFixedWorkerClaim is reserved for the coordinator holding both scope
// guards. authorityUntil is the earliest expiry of the external authority
// checked under those guards. A zero time means that authority has no expiry.
func (r *RunsRepo) grantFixedWorkerClaim(ctx context.Context, guard WorkerClaimGuard, ttl time.Duration,
	authorityUntil time.Time,
) (FixedWorkerClaim, error) {
	if !validWorkerClaimGuard(guard) || ttl < time.Millisecond {
		return FixedWorkerClaim{}, ErrFixedWorkerClaimConflict
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range workerClaimCASAttempts {
		command, err := r.loadWorkerClaimCommand(ctx, guard.RunID, true)
		if err != nil {
			return FixedWorkerClaim{}, err
		}
		if command.workerClaim == nil || command.workerClaim.Guard != guard {
			return FixedWorkerClaim{}, ErrFixedWorkerClaimConflict
		}
		claim := *command.workerClaim
		switch claim.State {
		case FixedWorkerClaimGranted:
			return liveFixedWorkerClaim(command)
		case FixedWorkerClaimAborted:
			return FixedWorkerClaim{}, ErrFixedWorkerClaimConflict
		}
		if !eligibleFirstWorkerClaim(command, claim.Ticket) {
			return FixedWorkerClaim{}, ErrFixedWorkerClaimConflict
		}
		leaseUntil := command.serverNow.Add(ttl).UnixMilli()
		until := min(claim.DeadlineMS, leaseUntil)
		if !authorityUntil.IsZero() {
			until = min(until, authorityUntil.UnixMilli())
		}
		if until <= command.serverNow.UnixMilli() {
			claim.State = FixedWorkerClaimAborted
			if applied, err := r.writeWorkerClaim(ctx, command, claim, noLeaseCondition); err != nil {
				return FixedWorkerClaim{}, err
			} else if applied {
				return FixedWorkerClaim{}, ErrFixedWorkerClaimExpired
			}
			continue
		}
		if until != claim.DeadlineMS {
			// Publish the tighter deadline before granting so Paxos evaluates
			// the external authority against DB time, including after a delay.
			claim.DeadlineMS = until
			if _, err := r.writeWorkerClaim(ctx, command, claim, noLeaseCondition); err != nil {
				return FixedWorkerClaim{}, err
			}
			continue
		}
		claim.State = FixedWorkerClaimGranted
		claim.LeaseUntilMS = leaseUntil
		if applied, err := r.writeWorkerClaim(ctx, command, claim, liveWorkerClaimWindow); err != nil {
			return FixedWorkerClaim{}, err
		} else if applied {
			return r.ValidateFixedWorkerLease(ctx, guard, claim.WorkerID, 1)
		}
	}
	return FixedWorkerClaim{}, ErrFixedWorkerClaimConflict
}

func liveFixedWorkerClaim(command runCommand) (FixedWorkerClaim, error) {
	claim := command.workerClaim.decision(command)
	if !claim.Live {
		return FixedWorkerClaim{}, runstore.ErrRunLeaseLost
	}
	return claim, nil
}

// ValidateFixedWorkerLease checks the exact first-claim lease before a Worker
// can act on a previously returned or recovered grant.
func (r *RunsRepo) ValidateFixedWorkerLease(ctx context.Context, guard WorkerClaimGuard, workerID string, generation int) (FixedWorkerClaim, error) {
	claim, found, err := r.ReadFixedWorkerClaim(ctx, guard)
	if err != nil {
		return FixedWorkerClaim{}, err
	}
	if !found || !claim.Live || claim.WorkerID != workerID || claim.Generation != generation {
		return FixedWorkerClaim{}, runstore.ErrRunLeaseLost
	}
	return claim, nil
}

// ResolveWorkerClaimGuard aborts an undecided exact claim before a protected
// project or Runner mutation proceeds. An epoch can advance only after an
// abort, which also proves that any older guard can no longer grant a lease.
func (r *RunsRepo) ResolveWorkerClaimGuard(ctx context.Context, guard WorkerClaimGuard) error {
	if !validWorkerClaimGuard(guard) {
		return ErrFixedWorkerClaimConflict
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range workerClaimCASAttempts {
		command, err := r.loadWorkerClaimCommand(ctx, guard.RunID, false)
		if err != nil {
			return err
		}
		current := command.workerClaim
		if current == nil || current.Guard.Epoch < guard.Epoch || current.Guard.Epoch == guard.Epoch && current.Guard != guard {
			return ErrFixedWorkerClaimConflict
		}
		if current.Guard.Epoch > guard.Epoch || current.State != FixedWorkerClaimPrepared {
			return nil
		}
		claim := *current
		claim.State = FixedWorkerClaimAborted
		if applied, err := r.writeWorkerClaim(ctx, command, claim, noLeaseCondition); err != nil || applied {
			return err
		}
	}
	return ErrFixedWorkerClaimConflict
}

// RecoverExpiredWorkerClaim cancels an abandoned preparation only if its
// database-clock window has closed. It leaves a granted lease unchanged.
func (r *RunsRepo) RecoverExpiredWorkerClaim(ctx context.Context, guard WorkerClaimGuard) (bool, error) {
	if !validWorkerClaimGuard(guard) {
		return false, ErrFixedWorkerClaimConflict
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range workerClaimCASAttempts {
		command, err := r.loadWorkerClaimCommand(ctx, guard.RunID, false)
		if err != nil {
			return false, err
		}
		current := command.workerClaim
		if current == nil || current.Guard != guard || current.State != FixedWorkerClaimPrepared ||
			current.DeadlineMS > command.serverNow.UnixMilli() {
			return false, nil
		}
		claim := *current
		claim.State = FixedWorkerClaimAborted
		if applied, err := r.writeWorkerClaim(ctx, command, claim, expiredWorkerClaimWindow); err != nil || applied {
			return applied, err
		}
	}
	return false, ErrFixedWorkerClaimConflict
}

func (r *RunsRepo) writeWorkerClaim(ctx context.Context, current runCommand, claim workerClaimEvidence,
	condition leaseCondition,
) (bool, error) {
	if current.version == math.MaxInt64 {
		return false, ErrFixedWorkerClaimConflict
	}
	payload, err := encodeWorkerClaimEvidence(&claim)
	if err != nil {
		return false, err
	}
	operation, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	version := current.version + 1
	fields := `command_version = ?, operation_id = ?, worker_claim = ?, worker_claim_until_ms = ?`
	args := []any{version, operation, payload, claim.DeadlineMS}
	if claim.State == FixedWorkerClaimGranted {
		fields += `, lease_owner = ?, lease_generation = ?, lease_until_ms = ?`
		args = append(args, claim.WorkerID, int64(1), claim.LeaseUntilMS)
	}
	where := ` WHERE command_id = ? IF command_version = ?` + string(condition)
	applied, err := r.cas(ctx, `UPDATE `+r.table+` SET `+fields+where, append(args, current.address, current.version)...)
	if err != nil {
		proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		decided, readErr := r.readCommandView(proof, current.address, false)
		if readErr == nil && decided.workerClaim != nil && *decided.workerClaim == claim {
			return true, nil
		}
		return false, errors.Join(ErrRunCommitUnknown, err)
	}
	return applied, nil
}
