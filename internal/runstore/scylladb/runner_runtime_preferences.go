// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
)

func (r *RunnersRepo) SetOwnedRunnerRuntimePreference(ctx context.Context, id string, ownerID int64,
	preference runnerstore.RuntimePreference, now time.Time,
) (domain.Runner, error) {
	return r.updateOwnedRuntimeProfile(ctx, id, ownerID, now, preference.Apply)
}

func (r *RunnersRepo) SetOwnedRunnerLoginModels(ctx context.Context, id string, ownerID int64, provider string, models []domain.CLIModel) (domain.Runner, error) {
	normalized, err := runnerstore.NormalizeLoginModels(provider, models)
	if err != nil {
		return domain.Runner{}, err
	}
	return r.updateOwnedRuntimeProfile(ctx, id, ownerID, time.Now(), func(runner domain.Runner) (domain.Runner, error) {
		if runner.RuntimeAuthMode(provider) != domain.RuntimeAuthLocal {
			return domain.Runner{}, runnerstore.ErrRunnerLocalLoginRequired
		}
		runner.LoginModels = runnerstore.ReplaceLoginModels(runner.LoginModels, provider, normalized)
		return runner, nil
	})
}

func (r *RunnersRepo) updateOwnedRuntimeProfile(ctx context.Context, id string, ownerID int64, now time.Time,
	apply func(domain.Runner) (domain.Runner, error),
) (domain.Runner, error) {
	if ownerID <= 0 {
		return domain.Runner{}, runnerstore.ErrShareForbidden
	}
	ctx, cancel := context.WithTimeout(ctx, runnerRegistryTimeout)
	defer cancel()
	if active, err := r.runnerOwnerActive(ctx, ownerID); err != nil || !active {
		if err != nil {
			return domain.Runner{}, err
		}
		return domain.Runner{}, runnerstore.ErrShareForbidden
	}
	for range maxRunnerCASAttempts {
		current, err := r.readRunner(ctx, id, true)
		if err != nil {
			return domain.Runner{}, err
		}
		if current.state != runnerRegistryActive {
			return domain.Runner{}, runnerstore.ErrNotFound
		}
		if current.ownerID != ownerID {
			return domain.Runner{}, runnerstore.ErrShareForbidden
		}
		runner, err := apply(current.runner())
		if err != nil {
			return domain.Runner{}, err
		}
		next := current
		next.profile.Runtimes, next.profile.LoginModels = runner.Runtimes, runner.LoginModels
		if err := advanceRunnerRow(&next, now.UnixMilli()); err != nil {
			return domain.Runner{}, err
		}
		applied, err := r.writeRunner(ctx, current, next, "", []string{"profile"})
		if err != nil {
			return domain.Runner{}, err
		}
		if applied {
			return next.runner(), nil
		}
	}
	return domain.Runner{}, runnerstore.ErrRegistrationConflict
}
