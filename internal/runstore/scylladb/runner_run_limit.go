// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/runnerstore"
)

func (r *RunnersRepo) SetOwnedRunnerRunLimit(ctx context.Context, id string, userID int64, limit int) error {
	if userID <= 0 || limit < 0 || !validRunnerID(id) {
		return runnerstore.ErrShareForbidden
	}
	ctx, cancel := context.WithTimeout(ctx, runnerRegistryTimeout)
	defer cancel()
	if live, err := r.runnerOwnerActive(ctx, userID); err != nil || !live {
		if err != nil {
			return err
		}
		return runnerstore.ErrShareForbidden
	}
	for range maxRunnerCASAttempts {
		current, err := r.readRunner(ctx, id, true)
		if errors.Is(err, runnerstore.ErrNotFound) || err == nil && (current.state != runnerRegistryActive || current.ownerID != userID) {
			return runnerstore.ErrShareForbidden
		}
		if err != nil || current.profile.RunLimit == limit {
			return err
		}
		next := current
		next.profile.RunLimit = limit
		if err := advanceRunnerRow(&next, time.Now().UnixMilli()); err != nil {
			return err
		}
		applied, err := r.writeRunner(ctx, current, next, "", []string{"profile"})
		if applied || err != nil {
			return err
		}
	}
	return runnerstore.ErrRegistrationConflict
}
