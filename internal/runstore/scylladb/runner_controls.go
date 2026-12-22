// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
)

type runnerUpdate func(*runnerRow) []string

func (r *RunnersRepo) RunnerHeartbeat(id string, runtimes []domain.RunnerRuntime, version string, native bool, now, expires time.Time) error {
	return r.heartbeat(id, "", runtimes, version, native, now, expires)
}

func (r *RunnersRepo) RunnerHeartbeatForSession(id, hash string, runtimes []domain.RunnerRuntime, version string, native bool, now, expires time.Time) error {
	digest, ok := runnerDigest(hash)
	if !ok {
		return runnerstore.ErrNotFound
	}
	return r.heartbeat(id, digest, runtimes, version, native, now, expires)
}

func (r *RunnersRepo) heartbeat(id, digest string, runtimes []domain.RunnerRuntime, version string, native bool, now, expires time.Time) error {
	if now.IsZero() || !expires.After(now) {
		return errors.New("invalid Runner heartbeat time or session expiry")
	}
	version = strings.TrimSpace(version)
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	ctx = runnerAuthorityHeartbeatTraceContext(ctx)
	_, err := r.changeRunner(ctx, id, digest, now, true, func(row *runnerRow) []string {
		if now.UnixMilli() < row.seenMS {
			return nil
		}
		row.profile.Runtimes = runnerstore.NormalizeRuntimes(runtimes, row.profile.Runtimes)
		row.profile.NativeSandboxAvailable = native
		if version != "" {
			row.profile.RunnerVersion = version
		}
		row.status, row.seenMS = domain.RunnerStatusOnline, now.UnixMilli()
		fields := []string{"runner_status", "last_seen_ms", "profile"}
		if row.hash != "" {
			row.expiresMS = max(row.expiresMS, expires.UnixMilli())
			fields = append(fields, "session_expires_ms")
		}
		return fields
	})
	return err
}

// MarkRunnerOffline is the trusted operational control. Daemon traffic uses
// MarkRunnerOfflineForSession to prevent a delayed request affecting a rotation.
func (r *RunnersRepo) MarkRunnerOffline(id string, now time.Time) error {
	return r.markRunnerOffline(id, "", now)
}

func (r *RunnersRepo) MarkRunnerOfflineForSession(id, hash string, now time.Time) error {
	digest, ok := runnerDigest(hash)
	if !ok {
		return runnerstore.ErrNotFound
	}
	return r.markRunnerOffline(id, digest, now)
}

func (r *RunnersRepo) markRunnerOffline(id, digest string, now time.Time) error {
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	_, err := r.changeRunner(ctx, id, digest, now, false, func(row *runnerRow) []string {
		if row.status == domain.RunnerStatusOffline || now.UnixMilli() < row.seenMS {
			return nil
		}
		row.status = domain.RunnerStatusOffline
		return []string{"runner_status"}
	})
	return err
}

func (r *RunnersRepo) MarkOfflineRunners(threshold time.Duration, now time.Time) {
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	cutoff := now.Add(-threshold).UnixMilli()
	offset := int(uint64(now.Unix()/30) % runnerInventoryBuckets)
	for step := range runnerInventoryBuckets {
		bucket := (offset + step) % runnerInventoryBuckets
		if err := ctx.Err(); err != nil {
			return
		}
		ids, err := r.runnerScopeIDs(ctx, runnerInventoryScope, bucket)
		if err != nil {
			continue
		}
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return
			}
			row, err := r.readRunner(ctx, id, false)
			if err != nil {
				continue
			}
			if row.state == runnerRegistryRevoked {
				_ = r.finishRunnerCleanup(ctx, row)
				continue
			}
			if row.status == domain.RunnerStatusOnline && row.seenMS > 0 && row.seenMS < cutoff {
				_, _ = r.changeRunner(ctx, id, "", now, false, func(row *runnerRow) []string {
					if row.status == domain.RunnerStatusOffline || row.seenMS == 0 || row.seenMS >= cutoff {
						return nil
					}
					row.status = domain.RunnerStatusOffline
					return []string{"runner_status"}
				})
			}
		}
	}
}

func (r *RunnersRepo) DeregisterRunner(id string, now time.Time) error {
	return r.deregisterRunner(id, "", now)
}

func (r *RunnersRepo) DeregisterRunnerForSession(id, hash string, now time.Time) error {
	digest, ok := runnerDigest(hash)
	if !ok {
		return runnerstore.ErrNotFound
	}
	return r.deregisterRunner(id, digest, now)
}

func (r *RunnersRepo) deregisterRunner(id, digest string, now time.Time) error {
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	row, err := r.changeRunner(ctx, id, digest, now, false, func(row *runnerRow) []string {
		row.state, row.status, row.hash, row.expiresMS = runnerRegistryRevoked, domain.RunnerStatusOffline, "", 0
		row.cleanupPending = true
		return []string{"runner_state", "runner_status", "session_hash", "session_expires_ms", "profile", "shares", "cleanup_pending"}
	})
	if errors.Is(err, runnerstore.ErrNotFound) && digest == "" {
		prior, readErr := r.readRunner(ctx, strings.TrimSpace(id), false)
		if readErr == nil && prior.state == runnerRegistryRevoked {
			return r.finishRunnerCleanup(ctx, prior)
		}
	}
	if err != nil {
		return err
	}
	return r.finishRunnerCleanup(ctx, row)
}

func (r *RunnersRepo) finishRunnerCleanup(ctx context.Context, row runnerRow) error {
	if row.state != runnerRegistryRevoked || !row.cleanupPending {
		return nil
	}
	r.queueMu.RLock()
	revoker := r.queueRevoker
	r.queueMu.RUnlock()
	if revoker == nil {
		return nil // an explicitly registered queue sweeper resumes the pending row
	}
	if err := revoker.ReconcileRevokedRunner(ctx, row.id); err != nil {
		return err
	}
	next := row
	next.cleanupPending = false
	if err := advanceRunnerRow(&next, time.Now().UnixMilli()); err != nil {
		return err
	}
	// Another sweeper is only allowed the same cleanup transition.
	_, err := r.writeRunner(ctx, row, next, "", []string{"cleanup_pending"})
	return err
}

func (r *RunnersRepo) changeRunner(ctx context.Context, id, digest string, now time.Time, readProfile bool, update runnerUpdate) (runnerRow, error) {
	id = strings.TrimSpace(id)
	if now.IsZero() {
		return runnerRow{}, errors.New("Runner mutation requires an observation time")
	}
	for range maxRunnerCASAttempts {
		row, err := r.readRunnerForChange(ctx, id, readProfile)
		if err != nil {
			return runnerRow{}, err
		}
		if row.state != runnerRegistryActive || digest != "" && !row.authorizedSession(digest) {
			return runnerRow{}, runnerstore.ErrNotFound
		}
		if digest != "" {
			if live, err := r.runnerOwnerActive(ctx, row.ownerID); !live || err != nil {
				if err != nil {
					return runnerRow{}, err
				}
				return runnerRow{}, runnerstore.ErrNotFound
			}
		}
		next := row
		columns := update(&next)
		if len(columns) == 0 {
			return row, nil
		}
		if err := advanceRunnerRow(&next, now.UnixMilli()); err != nil {
			return runnerRow{}, err
		}
		applied, err := r.writeRunner(ctx, row, next, digest, columns)
		if applied || err != nil {
			return next, err
		}
	}
	return runnerRow{}, runnerstore.ErrRegistrationConflict
}
