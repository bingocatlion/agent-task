package hub

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

// PrepareResumeInput identifies the exact active claim the Agent has inspected.
type PrepareResumeInput struct {
	Project         string `json:"project"`
	TaskID          string `json:"task_id"`
	LeaseGeneration int64  `json:"lease_generation"`
}

// ResumeCredential is presented only to the Agent that holds the active lease.
type ResumeCredential struct {
	RecoveryToken string    `json:"recovery_token"`
	ExpiresAt     time.Time `json:"expires_at"`
}

// ResumeTaskInput exchanges the short-lived recovery credential.
type ResumeTaskInput struct {
	Project       string `json:"project"`
	TaskID        string `json:"task_id"`
	RecoveryToken string `json:"recovery_token"`
}

// PrepareResume issues a new credential against the inspected lease generation.
func (s *Store) PrepareResume(ctx context.Context, actor Actor, in PrepareResumeInput) (ResumeCredential, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskResume)
	if err := workerAccess(actor, in.Project); err != nil {
		return ResumeCredential{}, err
	}
	if !validID(in.TaskID) || in.LeaseGeneration <= 0 {
		return ResumeCredential{}, fault("VALIDATION", "Task and current lease generation are required.")
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (ResumeCredential, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return ResumeCredential{}, err
		}
		until, err := sqlite.ReadHeldTaskLeaseDeadline(ctx, tx, in.Project, in.TaskID, actor.ID, in.LeaseGeneration, now)
		if errors.Is(err, sql.ErrNoRows) {
			return ResumeCredential{}, fault("LEASE_LOST", "This Agent no longer holds the inspected lease.")
		}
		if err != nil {
			return ResumeCredential{}, err
		}
		expires := min(until, now+storage.TaskRecoveryLifetime.Milliseconds())
		key := randomID(storage.TaskRecoveryPrefix)
		err = sqlite.SaveTaskRecoveryTicket(ctx, tx, in.TaskID, hash(key), in.LeaseGeneration, expires)
		return ResumeCredential{RecoveryToken: key, ExpiresAt: time.UnixMilli(expires).UTC()}, err
	})
}

// ResumeTask rotates the token and generation without creating a different
// task attempt. A retry recovers the same credential while that lease is current.
func (s *Store) ResumeTask(ctx context.Context, actor Actor, in ResumeTaskInput) (*Claim, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskResume)
	if err := workerAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if !validID(in.TaskID) || !strings.HasPrefix(in.RecoveryToken, storage.TaskRecoveryPrefix) || !validOwnerKey(in.RecoveryToken) {
		return nil, fault("VALIDATION", "Task and recovery credential are required.")
	}
	// The replacement is derived from the high-entropy credential. A retry
	// requires the original secret, while storage holds only digests of both.
	replacement := storage.ResumeTaskToken(in.RecoveryToken)
	digest := hash(replacement)
	return inTx(ctx, s.db, func(tx *sql.Tx) (*Claim, error) {
		now := s.now().UnixMilli()
		if err := requireActive(ctx, tx, actor, now); err != nil {
			return nil, err
		}
		recovery, err := sqlite.ReadTaskRecoveryState(ctx, tx, in.Project, in.TaskID, actor.ID, hash(in.RecoveryToken), now)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fault("LEASE_LOST", "The recovery credential is invalid, expired, or no longer current.")
		}
		if err != nil {
			return nil, err
		}
		if recovery.Consumed && (recovery.CurrentGeneration != recovery.TicketGeneration+1 || recovery.TokenDigest != digest) ||
			!recovery.Consumed && recovery.CurrentGeneration != recovery.TicketGeneration {
			return nil, fault("LEASE_LOST", "The recovered lease has changed.")
		}
		if !recovery.Consumed {
			if err := sqlite.RotateTaskLease(ctx, tx, in.Project, in.TaskID, digest); err != nil {
				return nil, err
			}
			if err := s.renew(ctx, tx, in.TaskID, actor.ID, now, PresenceInput{}); err != nil {
				return nil, err
			}
			if err := event(ctx, tx, in.Project, in.TaskID, actor.ID, "task_resumed", "doing", now); err != nil {
				return nil, err
			}
		}
		detail, err := taskInTx(ctx, tx, in.Project, in.TaskID)
		if err != nil {
			return nil, err
		}
		return &Claim{TaskDetail: detail, Token: replacement}, nil
	})
}
