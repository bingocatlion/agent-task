// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"fmt"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	compactDispatchEntries     = 64
	compactDispatchHeaderBytes = 1024 * 1024
	compactDispatchEntryBytes  = 64 * 1024
)

// A new dispatch usually contains just a small graph and initial events.
// Read those rows with their header in one command in the same snapshot
// session used for full readback. Leave larger projections, including any
// run with artifacts to hydrate, to the existing cursor-based reader.
func (r *RunsRepo) readCompactDispatchState(ctx context.Context, id string) (domain.Run, bool, error) {
	// Limit both the total rows and each joined row before embedding them.
	// One extra row lets the reader distinguish a complete graph from overflow.
	smallCount := bson.D{{Key: "$gte", Value: 0}, {Key: "$lte", Value: compactDispatchEntries}}
	headerSize := bson.D{{Key: "$lte", Value: bson.A{bson.D{{Key: "$bsonSize", Value: "$$ROOT"}}, compactDispatchHeaderBytes}}}
	entrySize := bson.D{{Key: "$lte", Value: bson.A{bson.D{{Key: "$bsonSize", Value: "$$ROOT"}}, compactDispatchEntryBytes}}}
	match := append(idFilter(id), bson.E{Key: "node_count", Value: smallCount}, bson.E{Key: "event_count", Value: smallCount},
		bson.E{Key: "artifact_count", Value: 0}, bson.E{Key: "$expr", Value: headerSize})
	entries := mongo.Pipeline{
		bson.D{{Key: "$match", Value: bson.D{{Key: "kind", Value: bson.D{{Key: "$in", Value: bson.A{nodeEntry, eventEntry, artifactEntry}}}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "kind", Value: 1}, {Key: "position", Value: 1}}}},
		bson.D{{Key: "$limit", Value: compactDispatchEntries + 1}},
		bson.D{{Key: "$project", Value: bson.D{{Key: "stream_node", Value: 0}, {Key: "timeline", Value: 0}}}},
		bson.D{{Key: "$replaceWith", Value: bson.D{{Key: "$cond", Value: bson.A{entrySize, "$$ROOT", bson.D{{Key: "oversize", Value: true}}}}}}},
	}
	cursor, err := r.db.Collection(runSnapshots).Aggregate(ctx, mongo.Pipeline{
		bson.D{{Key: "$match", Value: match}},
		bson.D{{Key: "$lookup", Value: bson.D{{Key: "from", Value: runEntries}, {Key: "localField", Value: "_id"},
			{Key: "foreignField", Value: "run_id"}, {Key: "pipeline", Value: entries}, {Key: "as", Value: "dispatch_entries"}}}},
	})
	if err != nil {
		return domain.Run{}, false, err
	}
	defer cursor.Close(ctx)
	if !cursor.Next(ctx) {
		return domain.Run{}, false, cursor.Err()
	}
	var doc struct {
		Snapshot runSnapshot `bson:",inline"`
		Entries  []struct {
			Entry    runEntry `bson:",inline"`
			Oversize bool     `bson:"oversize"`
		} `bson:"dispatch_entries"`
	}
	if err := cursor.Decode(&doc); err != nil {
		return domain.Run{}, false, err
	}
	if len(doc.Entries) > compactDispatchEntries {
		return domain.Run{}, false, nil
	}
	run, err := doc.Snapshot.decodeHeader()
	if err != nil {
		return domain.Run{}, false, err
	}
	if doc.Snapshot.HasNodeMap {
		run.Nodes = make(map[string]*domain.NodeRun, doc.Snapshot.NodeCount)
	}
	if doc.Snapshot.HasEventList {
		run.Events = make([]domain.RunEvent, 0, doc.Snapshot.EventCount)
	}
	for _, row := range doc.Entries {
		if row.Oversize || row.Entry.Kind == artifactEntry {
			return domain.Run{}, false, nil
		}
		if err := decodeEntry(&run, row.Entry); err != nil {
			return domain.Run{}, false, err
		}
	}
	if len(run.Nodes) != doc.Snapshot.NodeCount || len(run.Events) != doc.Snapshot.EventCount {
		return domain.Run{}, false, fmt.Errorf("incomplete MongoDB run projection for %q", id)
	}
	run.ArtifactCount = doc.Snapshot.ArtifactCount
	return run, true, nil
}
