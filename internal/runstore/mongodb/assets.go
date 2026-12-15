// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	executionSkills     = "execution_skills"
	executionMCPServers = "execution_mcp_servers"
)

type AssetsRepo struct {
	db *mongo.Database
}

func OpenAssetsRepo(ctx context.Context, db *mongo.Database) (*AssetsRepo, error) {
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return &AssetsRepo{db: db}, nil
}

type assetDoc struct {
	ID      string         `bson:"_id"`
	Payload []byte         `bson:"payload"`
	Files   []assetFileRef `bson:"files,omitempty"`
}

func assetPayload[T any](doc assetDoc) (T, error) {
	var value T
	if err := json.Unmarshal(doc.Payload, &value); err != nil {
		return value, errors.New("invalid MongoDB execution asset definition")
	}
	return value, nil
}

func readAssetDoc(ctx context.Context, collection *mongo.Collection, id string, lock bool) (assetDoc, error) {
	var doc assetDoc
	filter := idFilter(id)
	if lock {
		update := bson.D{{Key: "$inc", Value: bson.D{{Key: "write_guard", Value: 1}}}}
		err := collection.FindOneAndUpdate(ctx, filter, update).Decode(&doc)
		return doc, err
	}
	err := collection.FindOne(ctx, filter).Decode(&doc)
	return doc, err
}

func listAssets[T any](collection *mongo.Collection, decode func(assetDoc) (T, error)) []T {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	cursor, err := collection.Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return nil
	}
	defer cursor.Close(ctx)
	items := make([]T, 0)
	for cursor.Next(ctx) {
		var doc assetDoc
		if cursor.Decode(&doc) != nil {
			return nil
		}
		item, err := decode(doc)
		if err != nil {
			return nil
		}
		items = append(items, item)
	}
	if cursor.Err() != nil {
		return nil
	}
	return items
}

func writeAssetDoc[T any](ctx context.Context, collection *mongo.Collection, doc assetDoc, id string, value T) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if doc.ID == "" {
		doc.ID, doc.Payload = id, data
		_, err := collection.InsertOne(ctx, doc)
		if mongo.IsDuplicateKeyError(err) {
			return errWriteRace
		}
		return err
	}
	doc.Payload = data
	result, err := collection.ReplaceOne(ctx, idFilter(doc.ID), doc)
	if err == nil && result.MatchedCount != 1 {
		return errWriteRace
	}
	return err
}

func assetWrite(ctx context.Context, r *AssetsRepo, write func(context.Context) error) error {
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		return struct{}{}, write(ctx)
	})
	return err
}

func validateAssetID(id string) error {
	if id == "" {
		return errors.New("asset id is required")
	}
	return nil
}

func laterAssetTime(current time.Time) time.Time {
	now := time.Now().UTC()
	if !now.After(current) {
		return current.Add(time.Nanosecond)
	}
	return now
}
