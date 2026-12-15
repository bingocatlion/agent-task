// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

var _ runstore.Lifecycle = (*FixedTargetLifecycle)(nil)
var _ runstore.KeyedDispatchLifecycle = (*FixedTargetLifecycle)(nil)
var _ runstore.FixedAdmission = (*FixedTargetLifecycle)(nil)

// FixedTargetLifecycle provides the Engine lifecycle contract for explicitly
// dispatched runs. The trusted settings are copied at configuration time.
type FixedTargetLifecycle struct {
	*RunsRepo
	settings FixedTargetSettings
}

func NewFixedTargetLifecycle(runs *RunsRepo, settings FixedTargetSettings) (*FixedTargetLifecycle, error) {
	if runs == nil {
		return nil, errors.New("MongoDB execution run store is required")
	}
	if err := settings.validate(); err != nil {
		return nil, err
	}
	settings.PlatformRunnerIDs = slices.Clone(settings.PlatformRunnerIDs)
	return &FixedTargetLifecycle{RunsRepo: runs, settings: settings}, nil
}

func (r *FixedTargetLifecycle) CreateDispatchedRun(run domain.Run, dispatch runstore.Dispatch) (domain.Run, bool, error) {
	return r.CreateDispatchedRunContext(context.Background(), run, dispatch)
}

func (r *FixedTargetLifecycle) CreateDispatchedRunContext(ctx context.Context, run domain.Run, dispatch runstore.Dispatch) (domain.Run, bool, error) {
	return r.RunsRepo.CreateDispatchedRun(ctx, run, dispatch, r.settings)
}

// RequiresDispatchKey prevents Engine paths that currently rely on local or
// flexible Runner admission from writing to a different storage backend.
func (*FixedTargetLifecycle) RequiresDispatchKey() bool { return true }
