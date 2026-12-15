// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// Waiting gates are normally skipped by Worker recovery. Only a definitely
// detached child is marked for the standard waiting-run cancellation path.
func (r *RunsRepo) reconcileDetachedWaitingChild(ctx context.Context, candidate domain.Run) (domain.Run, error) {
	if err := r.checkStoredChildAttachment(ctx, candidate, false); !errors.Is(err, runstore.ErrRunChildConflict) {
		if errors.Is(err, runstore.ErrRunTargetUnavailable) {
			err = nil
		}
		return candidate, err
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Run, error) {
		if err := r.checkStoredChildAttachment(ctx, candidate, true); !errors.Is(err, runstore.ErrRunChildConflict) {
			if errors.Is(err, runstore.ErrRunTargetUnavailable) {
				err = nil
			}
			return candidate, err
		}
		var snapshot runSnapshot
		if err := r.lockRun(ctx, candidate.ID, nil, &snapshot); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return domain.Run{}, nil
			}
			return domain.Run{}, err
		}
		child, err := snapshot.decodeHeader()
		if err != nil || !liveStatus(child.Status) || child.CancelRequested {
			return child, err
		}
		return r.markDetachedChildCancel(ctx, child, snapshot)
	})
}

func (r *RunsRepo) markDetachedChildCancel(ctx context.Context, child domain.Run, snapshot runSnapshot) (domain.Run, error) {
	graphRevision := snapshot.WriteRevision
	if graphRevision == 0 {
		graphRevision = child.Revision
	}
	child.Revision++
	child.UpdatedAt = snapshot.LeaseState.LeaseReadAt
	child.CancelRequested, child.PauseRequested = true, false
	return child, r.writeSnapshot(ctx, child, bson.D{{Key: "write_revision", Value: graphRevision}})
}
