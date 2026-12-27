// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"github.com/gocql/gocql"
)

const maxRunnerCASAttempts = 5

func (r *RunnersRepo) RegisterRunner(proposed domain.Runner, renew bool) error {
	proposed.ID = strings.TrimSpace(proposed.ID)
	if !validRunnerID(proposed.ID) || proposed.OwnerUserID < 0 {
		return errors.New("a valid Runner ID and owner are required")
	}
	if proposed.SessionTokenHash != "" {
		digest, valid := runnerDigest(proposed.SessionTokenHash)
		if !valid {
			return errors.New("invalid ScyllaDB execution Runner session digest")
		}
		proposed.SessionTokenHash = digest
	} else if renew || proposed.SessionExpiresAt != nil {
		return errors.New("a renewed Runner session requires a new digest")
	}
	if proposed.Status == "" {
		proposed.Status = domain.RunnerStatusOffline
	}
	if proposed.Status != domain.RunnerStatusOnline && proposed.Status != domain.RunnerStatusOffline {
		return errors.New("invalid Runner registration status")
	}
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	if live, err := r.runnerOwnerActive(ctx, proposed.OwnerUserID); err != nil || !live {
		if err != nil {
			return err
		}
		return runnerstore.ErrNotFound
	}
	for range maxRunnerCASAttempts {
		current, err := r.readRunnerForChange(ctx, proposed.ID, true)
		missing := errors.Is(err, runnerstore.ErrNotFound)
		if err != nil && !missing {
			return err
		}
		if renew {
			if missing || current.state != runnerRegistryActive || current.ownerID != proposed.OwnerUserID {
				return runnerstore.ErrNotFound
			}
		} else if !missing {
			return runnerstore.ErrRegistrationConflict
		}
		if proposed.SessionTokenHash != "" && current.hash == proposed.SessionTokenHash {
			return runnerstore.ErrRegistrationConflict
		}
		next, err := prepareRunnerRegistration(current, proposed)
		if err != nil {
			return err
		}
		if next.hash != "" {
			if err := r.reserveRunnerSession(ctx, next); err != nil {
				return err
			}
		}
		if missing {
			if err := r.stageRunnerInventory(ctx, next); err != nil {
				return err
			}
		}
		applied, err := r.writeRunner(ctx, current, next, "", []string{
			"runner_status", "session_hash", "session_generation", "session_expires_ms", "last_seen_ms", "profile",
		})
		if applied || err != nil {
			return err
		}
	}
	return runnerstore.ErrRegistrationConflict
}

func prepareRunnerRegistration(current runnerRow, proposed domain.Runner) (runnerRow, error) {
	next := current
	now := time.Now().UTC().UnixMilli()
	if current.version == 0 {
		next.id, next.ownerID, next.state = proposed.ID, proposed.OwnerUserID, runnerRegistryActive
		next.createdMS = now
		if !proposed.CreatedAt.IsZero() {
			next.createdMS = proposed.CreatedAt.UnixMilli()
		}
		next.shares = []string{}
		next.profile.ID, next.profile.OwnerUserID = proposed.ID, proposed.OwnerUserID
		if proposed.OwnerUserID > 0 {
			next.profile.RunLimit = domain.DefaultRunnerRunLimit
		}
	}
	next.profile.Name, next.profile.OS, next.profile.Arch = proposed.Name, proposed.OS, proposed.Arch
	next.profile.RunnerVersion, next.profile.Labels = proposed.RunnerVersion, proposed.Labels
	next.profile.MaxConcurrency = max(proposed.MaxConcurrency, 1)
	next.profile.NativeSandboxAvailable = proposed.NativeSandboxAvailable
	next.profile.SupportsFamilyTasks = proposed.SupportsFamilyTasks
	next.profile.Runtimes = runnerstore.NormalizeRuntimes(proposed.Runtimes, current.profile.Runtimes)
	next.hash, next.expiresMS = proposed.SessionTokenHash, runnerMilliseconds(proposed.SessionExpiresAt)
	if next.hash != "" {
		if next.sessionGeneration == math.MaxInt64 {
			return runnerRow{}, errors.New("ScyllaDB Runner session generation is exhausted")
		}
		next.sessionGeneration++
	}
	next.status, next.seenMS = proposed.Status, max(current.seenMS, runnerMilliseconds(proposed.LastSeenAt))
	if err := advanceRunnerRow(&next, now); err != nil {
		return runnerRow{}, err
	}
	return next, nil
}

func advanceRunnerRow(row *runnerRow, now int64) error {
	if row.version == math.MaxInt64 {
		return errors.New("ScyllaDB Runner row version is exhausted")
	}
	operation, err := gocql.RandomUUID()
	if err != nil {
		return err
	}
	row.version++
	row.operation = operation
	row.updatedMS = max(now, row.updatedMS)
	return nil
}

func (r *RunnersRepo) reserveRunnerSession(ctx context.Context, next runnerRow) error {
	query := "INSERT INTO " + r.sessions + " (session_hash, runner_id, session_generation) VALUES (?, ?, ?) IF NOT EXISTS"
	applied, err := (catalogDB{session: r.session}).catalogLWT(ctx, query, next.hash, next.id, next.sessionGeneration)
	if err == nil && applied {
		return nil
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	id, generation, readErr := r.readSessionCandidate(check, next.hash)
	if readErr == nil && id == next.id && generation == next.sessionGeneration {
		return nil
	}
	if readErr == nil {
		return runnerstore.ErrRegistrationConflict
	}
	return ErrRunnerCommitUnknown
}

func encodeRunnerPayload(row runnerRow) ([]byte, []byte, error) {
	if row.state == runnerRegistryRevoked {
		return nil, nil, nil
	}
	profile, err := json.Marshal(row.profile)
	if err != nil {
		return nil, nil, errors.New("could not encode ScyllaDB execution Runner profile")
	}
	shares, err := json.Marshal(row.shares)
	if err != nil {
		return nil, nil, errors.New("could not encode ScyllaDB execution Runner project grants")
	}
	return profile, shares, nil
}

// requiredDigest is set only for an authenticated daemon mutation. Its expiry
// is rechecked by ScyllaDB as part of the same conditional primary-row write.
func (r *RunnersRepo) writeRunner(ctx context.Context, current, next runnerRow, requiredDigest string, changedColumns []string) (bool, error) {
	profile, shares, err := encodeRunnerPayload(next)
	if err != nil {
		return false, err
	}
	var applied bool
	if current.version == 0 {
		query := `INSERT INTO ` + r.registry + ` (runner_id, owner_user_id, runner_state, runner_status, row_version, operation_id,
			session_hash, session_generation, session_expires_ms, last_seen_ms, created_ms, updated_ms, cleanup_pending, profile, shares)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`
		applied, err = (catalogDB{session: r.session}).catalogLWT(ctx, query, next.id, next.ownerID, next.state, next.status, next.version,
			next.operation, next.hash, next.sessionGeneration, next.expiresMS, next.seenMS, next.createdMS, next.updatedMS, next.cleanupPending, profile, shares)
	} else {
		fields := []string{"row_version = ?", "operation_id = ?", "updated_ms = ?"}
		args := []any{next.version, next.operation, next.updatedMS}
		for _, field := range changedColumns {
			var value any
			switch field {
			case "runner_state":
				value = next.state
			case "runner_status":
				value = next.status
			case "session_hash":
				value = next.hash
			case "session_generation":
				value = next.sessionGeneration
			case "session_expires_ms":
				value = next.expiresMS
			case "last_seen_ms":
				value = next.seenMS
			case "profile":
				value = profile
			case "shares":
				value = shares
			case "cleanup_pending":
				value = next.cleanupPending
			default:
				return false, errors.New("invalid Runner authority write field")
			}
			fields, args = append(fields, field+" = ?"), append(args, value)
		}
		var clearGuard, guardCondition string
		var guardArgs []any
		if r.workerClaims.enabled && workerClaimRunnerAuthorityChanged(current, next) {
			clearGuard, guardCondition, guardArgs, err = r.workerClaims.authorityWriteCondition(ctx, current.workerClaim)
			if err != nil {
				return false, err
			}
		}
		query := "UPDATE " + r.registry + " SET " + strings.Join(fields, ", ") + clearGuard +
			" WHERE runner_id = ? IF row_version = ? AND operation_id = ?" + guardCondition
		args = append(args, next.id, current.version, current.operation)
		args = append(args, guardArgs...)
		if requiredDigest != "" {
			query += " AND runner_state = ? AND session_hash = ? AND session_generation = ?"
			args = append(args, runnerRegistryActive, requiredDigest, current.sessionGeneration)
			if current.expiresMS == 0 {
				query += " AND session_expires_ms = 0"
			} else {
				query += " AND session_expires_ms > toUnixTimestamp(now())"
			}
		}
		applied, err = (catalogDB{session: r.session}).catalogLWT(ctx, query, args...)
	}
	if err == nil {
		if applied {
			traceRunnerAuthorityCommit(ctx, current, next, false)
		}
		return applied, nil
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	row, readErr := r.readRunner(check, next.id, false)
	if readErr == nil && row.version == next.version && row.operation == next.operation {
		traceRunnerAuthorityCommit(ctx, current, next, true)
		return true, nil
	}
	return false, ErrRunnerCommitUnknown
}
