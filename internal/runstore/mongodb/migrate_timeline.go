// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"fmt"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const projectionMigrationBatchSize = 64

// backfillTimeline builds indexes' derived fields without replacing the
// original payloads. The explicit installer runs it before recording v3.
func backfillTimeline(ctx context.Context, db *mongo.Database) error {
	entries := db.Collection(runEntries)
	observations := bson.D{
		{Key: "kind", Value: bson.D{{Key: "$in", Value: bson.A{eventEntry, logEntry, telemetryEntry}}}},
		{Key: "timeline", Value: bson.D{{Key: "$exists", Value: false}}},
	}
	if err := backfillProjection(ctx, entries, observations, func(row projectionRow) (bson.E, error) {
		var meta *entryTimeline
		var err error
		switch row.Entry.Kind {
		case eventEntry:
			meta, err = timelineFromPayload[domain.RunEvent](row.Entry)
		case logEntry:
			meta, err = timelineFromPayload[domain.LogRecord](row.Entry)
		case telemetryEntry:
			meta, err = timelineFromPayload[domain.TelemetryEvent](row.Entry)
		default:
			err = fmt.Errorf("unknown timeline row kind %q", row.Entry.Kind)
		}
		return bson.E{Key: "timeline", Value: meta}, err
	}); err != nil {
		return err
	}
	nodes := bson.D{{Key: "kind", Value: nodeEntry}, {Key: "stream_node", Value: bson.D{{Key: "$exists", Value: false}}}}
	if err := backfillProjection(ctx, entries, nodes, func(row projectionRow) (bson.E, error) {
		var node *domain.NodeRun
		if err := json.Unmarshal(row.Entry.Payload, &node); err != nil {
			return bson.E{}, err
		}
		payload, err := streamNodePayload(node)
		return bson.E{Key: "stream_node", Value: payload}, err
	}); err != nil {
		return err
	}
	snapshots := bson.D{{Key: "timeline", Value: bson.D{{Key: "$exists", Value: false}}}}
	return backfillProjection(ctx, db.Collection(runSnapshots), snapshots, func(row projectionRow) (bson.E, error) {
		var run domain.Run
		if err := json.Unmarshal(row.Entry.Payload, &run); err != nil {
			return bson.E{}, err
		}
		return bson.E{Key: "timeline", Value: timelineCountersFor(run)}, nil
	})
}

type projectionRow struct {
	ID        any      `bson:"_id"`
	ProjectID *string  `bson:"project_id"`
	Entry     runEntry `bson:",inline"`
}

func backfillProjection(ctx context.Context, collection *mongo.Collection, filter bson.D,
	project func(projectionRow) (bson.E, error),
) error {
	opts := options.Find().SetBatchSize(projectionMigrationBatchSize).
		SetProjection(bson.D{{Key: "kind", Value: 1}, {Key: "position", Value: 1}, {Key: "payload", Value: 1}, {Key: "project_id", Value: 1}})
	rows, err := collection.Find(ctx, filter, opts)
	if err != nil {
		return err
	}
	defer rows.Close(ctx)
	updates := make([]mongo.WriteModel, 0, projectionMigrationBatchSize)
	for rows.Next(ctx) {
		var row projectionRow
		if err := rows.Decode(&row); err != nil {
			return err
		}
		value, err := project(row)
		if err != nil {
			return fmt.Errorf("backfill projection fields in %s: %w", collection.Name(), err)
		}
		match := append(idFilter(row.ID), bson.E{Key: value.Key, Value: bson.D{{Key: "$exists", Value: false}}})
		updates = append(updates, mongo.NewUpdateOneModel().SetFilter(match).SetUpdate(setFields(bson.D{value})))
		if len(updates) == cap(updates) {
			if _, err := collection.BulkWrite(ctx, updates); err != nil {
				return err
			}
			updates = updates[:0]
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(updates) > 0 {
		_, err = collection.BulkWrite(ctx, updates)
	}
	return err
}
