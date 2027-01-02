// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

var _ runstore.Lifecycle = (*FixedTargetLifecycle)(nil)
var _ runstore.KeyedDispatchLifecycle = (*FixedTargetLifecycle)(nil)
var _ runstore.CommittedDispatchStateReader = (*FixedTargetLifecycle)(nil)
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

// ChecksPinnedDispatchWorkflowSnapshot reports that creation verifies the
// project workflow revision in the same transaction as the dispatch.
func (*FixedTargetLifecycle) ChecksPinnedDispatchWorkflowSnapshot() bool { return true }

func (r *FixedTargetLifecycle) RunStateAfterDispatch(id string, committedRevision int) (domain.Run, bool) {
	if !r.snapshotRead {
		return r.RunState(id)
	}
	// A fresh snapshot session selects the primary's latest majority-committed
	// state. The driver pins the header timestamp for the entries and blobs.
	run, err := readExecutionSnapshot(context.Background(), r.db.Client(), func(ctx context.Context) (domain.Run, error) {
		return r.readRun(ctx, id, runState)
	})
	if err == nil && run.ID != "" && run.Revision >= committedRevision {
		return run, true
	}
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Run{}, false
	}
	// Recheck a snapshot that did not contain the just-acknowledged revision.
	if current, ok := r.RunState(id); ok && current.Revision >= committedRevision {
		return current, true
	}
	return domain.Run{}, false
}

// RequiresDispatchKey prevents Engine paths that currently rely on local or
// flexible Runner admission from writing to a different storage backend.
func (*FixedTargetLifecycle) RequiresDispatchKey() bool { return true }
