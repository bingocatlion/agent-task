// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// MongoDB 8.0 was verified with the execution replica's snapshot transactions.
const mongoDispatchIndexedReplayWireVersion = 25

func (r *RunsRepo) readDispatchReplayEntry(ctx context.Context, id dispatchID) (dispatchCommand, error) {
	keys := r.db.Collection(dispatchKeys)
	if r.indexedReplay {
		return readIndexedDispatchReplay(ctx, keys, id)
	}

	var entry dispatchCommand
	filter := idFilter(id)
	err := keys.FindOne(ctx, filter).Decode(&entry)
	if errors.Is(err, mongo.ErrNoDocuments) {
		// Reconciliation stays available while the derived index is rebuilt.
		err = r.db.Collection(dispatchCommands).FindOne(ctx, filter).Decode(&entry)
	}
	return entry, err
}

func readIndexedDispatchReplay(ctx context.Context, keys *mongo.Collection, id dispatchID) (dispatchCommand, error) {
	var entry dispatchCommand
	indexed := bson.D{{Key: "$limit", Value: 1}}
	empty := bson.D{{Key: "$eq", Value: bson.A{bson.D{{Key: "$size", Value: "$indexed"}}, 0}}}
	literalID := bson.D{{Key: "$literal", Value: id}}
	fallback := bson.D{{Key: "$cond", Value: bson.A{empty, literalID, bson.A{}}}}
	// The exact index match bounds the facet to one row. It emits an empty
	// envelope on a miss, so the command lookup can use the same snapshot.
	// A hit drives the lookup with an empty array instead of reading a command.
	cursor, err := keys.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: idFilter(id)}},
		{{Key: "$facet", Value: bson.D{{Key: "indexed", Value: mongo.Pipeline{indexed}}}}},
		{{Key: "$addFields", Value: bson.D{{Key: "fallback_key", Value: fallback}}}},
		{{Key: "$lookup", Value: bson.D{
			{Key: "from", Value: dispatchCommands}, {Key: "localField", Value: "fallback_key"},
			{Key: "foreignField", Value: "_id"}, {Key: "as", Value: "canonical"},
		}}},
	})
	if err != nil {
		return entry, err
	}
	var results []struct {
		Indexed   []bson.Raw `bson:"indexed"`
		Canonical []bson.Raw `bson:"canonical"`
	}
	if err := cursor.All(ctx, &results); err != nil {
		return entry, err
	}
	if len(results) != 1 {
		return entry, errors.New("invalid MongoDB dispatch replay lookup envelope")
	}
	matches := results[0].Indexed
	if len(matches) == 0 {
		matches = results[0].Canonical
	}
	switch len(matches) {
	case 0:
		return entry, mongo.ErrNoDocuments
	case 1:
		err := bson.Unmarshal(matches[0], &entry)
		return entry, err
	default:
		return entry, errors.New("MongoDB dispatch replay lookup returned duplicate keys")
	}
}
