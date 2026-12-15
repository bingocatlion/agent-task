// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const runParentIndex = "run_parent"

// DispatchChildRunIDs searches the durable parent reference. A child still
// counts while a reworked parent node no longer references it.
func (r *RunsRepo) DispatchChildRunIDs(runID string) ([]string, error) {
	if runID == "" {
		return []string{}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := bson.D{{Key: "parent_run_id", Value: runID}}
	opts := options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}).
		SetHint(runParentIndex).SetSort(bson.D{{Key: "_id", Value: 1}})
	rows, err := r.db.Collection(runSnapshots).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	var children []struct {
		ID string `bson:"_id"`
	}
	if err := rows.All(ctx, &children); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(children))
	for _, child := range children {
		ids = append(ids, child.ID)
	}
	return ids, nil
}

// Run lineage was previously part of the header JSON. Persist the immutable
// parent as its own field so settlement must only read matching IDs.
func backfillRunLineage(ctx context.Context, db *mongo.Database) error {
	filter := bson.D{{Key: "parent_run_id", Value: bson.D{{Key: "$exists", Value: false}}}}
	return backfillProjection(ctx, db.Collection(runSnapshots), filter, func(row projectionRow) (bson.E, error) {
		var src struct {
			ID      string `json:"id"`
			Context struct {
				ProjectID   string `json:"projectId"`
				ParentRunID string `json:"parentRunId"`
			} `json:"executionContext"`
		}
		id, valid := row.ID.(string)
		if err := json.Unmarshal(row.Entry.Payload, &src); err != nil || !valid || id == "" || id != src.ID ||
			row.ProjectID == nil || *row.ProjectID != src.Context.ProjectID || src.Context.ParentRunID == id {
			return bson.E{}, errors.New("invalid stored run lineage source")
		}
		return bson.E{Key: "parent_run_id", Value: src.Context.ParentRunID}, nil
	})
}
