// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func (r *RunnersRepo) SetOwnedRunnerLoginModels(ctx context.Context, id string, ownerID int64, provider string, models []domain.CLIModel) (domain.Runner, error) {
	if ownerID <= 0 {
		return domain.Runner{}, runnerstore.ErrShareForbidden
	}
	normalized, err := runnerstore.NormalizeLoginModels(provider, models)
	if err != nil {
		return domain.Runner{}, err
	}
	updated, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Runner, error) {
		filter := append(idFilter(id), activeRunnerRegistryEntries())
		var row runnerRegistryDoc
		if err := r.lockRunnerRegistry(ctx, filter, &row); err != nil {
			return domain.Runner{}, err
		}
		runner := row.runner()
		if runner.OwnerUserID != ownerID {
			return domain.Runner{}, runnerstore.ErrShareForbidden
		}
		if runner.RuntimeAuthMode(provider) != domain.RuntimeAuthLocal {
			return domain.Runner{}, runnerstore.ErrRunnerLocalLoginRequired
		}
		runner.LoginModels = runnerstore.ReplaceLoginModels(runner.LoginModels, provider, normalized)
		runner.UpdatedAt = time.Now().UTC()
		fields := bson.D{{Key: "login_models", Value: runner.LoginModels}, {Key: "updated_at_ns", Value: runner.UpdatedAt.UnixNano()}}
		if _, err := r.db.Collection(runnerRegistryEntries).UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: fields}}); err != nil {
			return domain.Runner{}, err
		}
		return runner, nil
	})
	return updated, runnerRegistryWriteError(err)
}
