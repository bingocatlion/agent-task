// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func (r *RunnersRepo) SetOwnedRunnerRuntimePreference(ctx context.Context, id string, ownerID int64,
	preference runnerstore.RuntimePreference, now time.Time,
) (domain.Runner, error) {
	if ownerID <= 0 {
		return domain.Runner{}, runnerstore.ErrShareForbidden
	}
	updated, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Runner, error) {
		filter := append(idFilter(id), activeRunnerRegistryEntries())
		var row runnerRegistryDoc
		if err := r.lockRunnerRegistry(ctx, filter, &row); err != nil {
			return domain.Runner{}, err
		}
		if row.OwnerUserID != ownerID {
			return domain.Runner{}, runnerstore.ErrShareForbidden
		}
		next, err := preference.Apply(row.runner())
		if err != nil {
			return domain.Runner{}, err
		}
		fields := bson.D{{Key: "runtimes", Value: next.Runtimes}, {Key: "updated_at_ns", Value: now.UnixNano()}}
		if _, err := r.db.Collection(runnerRegistryEntries).UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: fields}}); err != nil {
			return domain.Runner{}, err
		}
		next.UpdatedAt = now
		return next, nil
	})
	return updated, runnerRegistryWriteError(err)
}
