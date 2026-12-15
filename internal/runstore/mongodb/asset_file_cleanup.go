// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (r *AssetsRepo) cleanUpAssetWrite(staged []assetFileRef) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if len(staged) != 0 {
		// A timed out commit can have succeeded. Never retire a published
		// generation during caller cleanup, including after an unknown result.
		_, _ = r.db.Collection(assetFileManifests).UpdateMany(ctx, assetRefFilter(staged, assetFileStaging), assetFileRetireUpdate())
	}
	_ = r.sweepAssetFiles(ctx, time.Now())
}

func (r *AssetsRepo) sweepAssetFiles(ctx context.Context, now time.Time) error {
	manifests := r.db.Collection(assetFileManifests)
	due := bson.E{Key: "cleanup_at", Value: bson.D{{Key: "$lte", Value: now}}}
	filter := bson.D{due, {Key: "state", Value: bson.D{{Key: "$in", Value: bson.A{assetFileStaging, assetFileGarbage}}}}}
	opts := options.Find().SetSort(bson.D{{Key: "cleanup_at", Value: 1}, {Key: "_id", Value: 1}}).SetLimit(32)
	cursor, err := manifests.Find(ctx, filter, opts)
	if err != nil {
		return err
	}
	var candidates []assetFileManifest
	if err := cursor.All(ctx, &candidates); err != nil {
		return err
	}
	for _, item := range candidates {
		if item.State == assetFileStaging {
			changed, err := manifests.UpdateOne(ctx, append(assetFileState(item.ID, item.State), due), assetFileRetireUpdate())
			if err != nil {
				return err
			}
			if changed.MatchedCount == 0 {
				continue
			}
		}
		if err := r.removeAssetFileGarbage(ctx, item.ID); err != nil {
			return err
		}
	}
	return nil
}

func (r *AssetsRepo) removeAssetFileGarbage(ctx context.Context, id bson.ObjectID) error {
	parts := r.db.Collection(assetFileChunks)
	cursor, err := parts.Find(ctx, assetFileParts(id), options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return err
	}
	var keys []assetFileChunk
	if err := cursor.All(ctx, &keys); err != nil {
		return err
	}
	// No new parts can be written once the staging marker is garbage.
	// Bounded individual writes avoid retaining large deletions in one tx.
	for _, chunk := range keys {
		if _, err := parts.DeleteOne(ctx, idFilter(chunk.ID)); err != nil {
			return err
		}
	}
	_, err = r.db.Collection(assetFileManifests).DeleteOne(ctx, assetFileState(id, assetFileGarbage))
	return err
}
