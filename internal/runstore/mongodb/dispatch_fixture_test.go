// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

// These legacy storage fixtures inject quota/failover deliberately, without
// exposing a policy override through the production dispatcher.
func (r *RunsRepo) createDispatchedRunWithPolicy(ctx context.Context, run domain.Run, dispatch runstore.Dispatch,
	resolve func(context.Context) (dispatchAdmission, error),
) (domain.Run, bool, error) {
	entry := newDispatchCommand(run, dispatch)
	result, err := r.applyDispatch(ctx, entry, nil, func(context.Context) (createDispatchRun, error) {
		return func(ctx context.Context) (domain.Run, error) {
			if err := checkInitialRun(run, dispatch); err != nil {
				return domain.Run{}, err
			}
			policy, err := resolve(ctx)
			if err != nil {
				return domain.Run{}, err
			}
			if err := checkAdmissionPolicy(run, policy); err != nil {
				return domain.Run{}, err
			}
			if err := r.lockAdmissionBucket(ctx, policy.Bucket); err != nil {
				return domain.Run{}, err
			}
			return r.createAdmittedRun(ctx, run, entry.AppliedAt, policy, nil)
		}, nil
	})
	return result.run, result.created, err
}

func (r *RunsRepo) promoteQueuedRunWithPolicy(ctx context.Context, bucket string,
	resolve func(context.Context, domain.Run) (dispatchAdmission, error),
) (string, error) {
	result, err := r.advanceQueuedHead(ctx, bucket, func(ctx context.Context, run domain.Run) (fixedQueueDecision, error) {
		policy, err := resolve(ctx, run)
		return fixedQueueDecision{policy: policy}, err
	})
	return result.claimedID, err
}
