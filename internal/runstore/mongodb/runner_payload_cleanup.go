// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	runnerPayloadCleanupTimeout = 2 * time.Second
	runnerPayloadCleanupGroups  = 8
	runnerPayloadCleanupParts   = 128
)

func retireRunnerPayloadUpdate() bson.D {
	return bson.D{{Key: "$set", Value: bson.D{
		{Key: "state", Value: runnerPayloadGarbage}, {Key: "cleanup_at", Value: time.Now()},
	}}}
}

func (r *RunnersRepo) discardStagedRunnerPayload(id bson.ObjectID) {
	if id.IsZero() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), runnerPayloadCleanupTimeout)
	defer cancel()
	// If publication actually committed after an ambiguous response, this
	// conditional write cannot change the live generation into garbage.
	filter := runnerPayloadManifestFilter(id, runnerPayloadStaging)
	result, err := r.db.Collection(runnerTaskPayloadManifests).UpdateOne(ctx, filter, retireRunnerPayloadUpdate())
	if err == nil && result.MatchedCount == 1 {
		_ = r.cleanRunnerPayload(ctx, id)
	}
}

func (r *RunnersRepo) cleanRetiredRunnerPayload(id bson.ObjectID) {
	if id.IsZero() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), runnerPayloadCleanupTimeout)
	defer cancel()
	_ = r.cleanRunnerPayload(ctx, id)
}

func (r *RunnersRepo) cleanRunnerPayload(ctx context.Context, id bson.ObjectID) error {
	manifests := r.db.Collection(runnerTaskPayloadManifests)
	filter := runnerPayloadManifestFilter(id, runnerPayloadGarbage)
	if err := manifests.FindOne(ctx, filter).Err(); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil
		}
		return err
	}
	// Garbage never becomes published again. Delete parts in individual
	// writes so clearing old credentials cannot exhaust transaction cache.
	parts := r.db.Collection(runnerTaskPayloads)
	projection := options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}).SetLimit(runnerPayloadCleanupParts + 1)
	rows, err := parts.Find(ctx, runnerPayloadFilter(id), projection)
	if err != nil {
		return err
	}
	var candidates []struct {
		ID runnerTaskPayloadKey `bson:"_id"`
	}
	if err := rows.All(ctx, &candidates); err != nil {
		return err
	}
	for _, part := range candidates[:min(len(candidates), runnerPayloadCleanupParts)] {
		if _, err := parts.DeleteOne(ctx, bson.D{{Key: "_id", Value: part.ID}}); err != nil {
			return err
		}
	}
	if len(candidates) > runnerPayloadCleanupParts {
		return nil
	}
	_, err = manifests.DeleteOne(ctx, filter)
	return err
}

func (r *RunnersRepo) sweepRunnerTaskPayloads(ctx context.Context, now time.Time) error {
	state := bson.D{{Key: "$in", Value: bson.A{runnerPayloadStaging, runnerPayloadGarbage}}}
	due := bson.D{{Key: "$lte", Value: now}}
	filter := bson.D{{Key: "state", Value: state}, {Key: "cleanup_at", Value: due}}
	opts := options.Find().SetSort(bson.D{{Key: "cleanup_at", Value: 1}, {Key: "_id", Value: 1}}).SetLimit(runnerPayloadCleanupGroups)
	manifests := r.db.Collection(runnerTaskPayloadManifests)
	rows, err := manifests.Find(ctx, filter, opts)
	if err != nil {
		return err
	}
	var candidates []runnerTaskPayloadManifest
	if err := rows.All(ctx, &candidates); err != nil {
		return err
	}
	for _, candidate := range candidates {
		if candidate.State == runnerPayloadStaging {
			filter := append(runnerPayloadManifestFilter(candidate.ID, runnerPayloadStaging), bson.E{Key: "cleanup_at", Value: due})
			result, err := manifests.UpdateOne(ctx, filter, retireRunnerPayloadUpdate())
			if err != nil {
				return err
			}
			if result.MatchedCount != 1 {
				continue
			}
		}
		if err := r.cleanRunnerPayload(ctx, candidate.ID); err != nil {
			return err
		}
	}
	return nil
}
