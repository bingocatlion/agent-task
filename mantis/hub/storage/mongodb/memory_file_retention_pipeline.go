// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

// fileRevisionScope covers only ordinary Owner workspace revisions in the fenced project.
func fileRevisionScope(p projectID) bson.D {
	return append(projectTaskFilter(p), bson.E{Key: "_id.scope", Value: "file"},
		bson.E{Key: "_id.task", Value: ""}, bson.E{Key: "_id.owner", Value: ""})
}

// memoryFileRetentionPipeline orders old revisions and excludes newer history, the head, pins and conflict references.
func memoryFileRetentionPipeline(p projectID, in storage.MemoryFileRetentionInput, cutoff time.Time) mongo.Pipeline {
	age := append(fileRevisionScope(p), bson.E{Key: "created_at", Value: bson.D{{Key: "$lt", Value: cutoff}}})
	order := bson.D{{Key: "created_at", Value: 1}, {Key: "_id.key", Value: 1}, {Key: "_id.version", Value: 1}}
	// Match the exact BSON field order of the compound memoryID.
	headID := bson.D{{Key: "tenant", Value: "$_id.tenant"}, {Key: "project", Value: "$_id.project"},
		{Key: "scope", Value: "$_id.scope"}, {Key: "task", Value: "$_id.task"}, {Key: "owner", Value: "$_id.owner"}, {Key: "key", Value: "$_id.key"}}
	headQuery := mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "$expr", Value: bson.D{{Key: "$eq", Value: bson.A{"$_id", "$$head_id"}}}}}}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: 0}, {Key: "version", Value: 1}, {Key: "retired", Value: 1}}}},
	}
	headBounds := bson.D{{Key: "$expr", Value: bson.D{{Key: "$and", Value: bson.A{
		bson.D{{Key: "$lt", Value: bson.A{"$_id.version", "$head.version"}}},
		bson.D{{Key: "$ne", Value: bson.A{"$_id.version", "$head.retired"}}},
	}}}}}
	pins := bson.D{{Key: "from", Value: memoryFilePinCollection}, {Key: "localField", Value: "_id"},
		{Key: "foreignField", Value: "_id"}, {Key: "as", Value: "pins"}}
	newerCount := bson.D{{Key: "$arrayElemAt", Value: bson.A{"$newer_rows.count", 0}}}
	return mongo.Pipeline{
		{{Key: "$match", Value: age}},
		{{Key: "$sort", Value: order}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}, {Key: "created_at", Value: 1}}}},
		{{Key: "$lookup", Value: retentionLookup(memoryHeadCollection, "head", bson.D{{Key: "head_id", Value: headID}}, headQuery)}},
		{{Key: "$unwind", Value: "$head"}},
		{{Key: "$match", Value: headBounds}},
		{{Key: "$lookup", Value: memoryFileNewerLookup(p, in.FileKeepVersions)}},
		{{Key: "$set", Value: bson.D{{Key: "newer", Value: newerCount}}}},
		{{Key: "$match", Value: bson.D{{Key: "newer", Value: in.FileKeepVersions}}}},
		{{Key: "$lookup", Value: pins}},
		{{Key: "$match", Value: bson.D{{Key: "pins.0", Value: bson.D{{Key: "$exists", Value: false}}}}}},
		{{Key: "$lookup", Value: memoryFileConflictLookup(p)}},
		{{Key: "$match", Value: bson.D{{Key: "conflicts.0", Value: bson.D{{Key: "$exists", Value: false}}}}}},
		{{Key: "$limit", Value: in.Limit}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}, {Key: "created_at", Value: 1}, {Key: "newer", Value: 1},
			{Key: "current", Value: "$head.version"}, {Key: "retired", Value: "$head.retired"}}}},
	}
}

// retentionLookup builds a scoped correlated lookup without materializing an entire history.
func retentionLookup(collection, output string, vars bson.D, pipeline mongo.Pipeline) bson.D {
	return bson.D{{Key: "from", Value: collection}, {Key: "let", Value: vars}, {Key: "pipeline", Value: pipeline}, {Key: "as", Value: output}}
}

// memoryFileNewerLookup counts only as many newer rows as the retention decision requires.
func memoryFileNewerLookup(p projectID, keep int) bson.D {
	expr := bson.D{{Key: "$and", Value: bson.A{
		bson.D{{Key: "$eq", Value: bson.A{"$_id.key", "$$key"}}},
		bson.D{{Key: "$gt", Value: bson.A{"$_id.version", "$$version"}}},
	}}}
	filter := append(fileRevisionScope(p), bson.E{Key: "$expr", Value: expr})
	pipeline := mongo.Pipeline{{{Key: "$match", Value: filter}}, {{Key: "$limit", Value: keep}}, {{Key: "$count", Value: "count"}}}
	vars := bson.D{{Key: "key", Value: "$_id.key"}, {Key: "version", Value: "$_id.version"}}
	return retentionLookup(memoryRevisionCollection, "newer_rows", vars, pipeline)
}

// memoryFileConflictLookup protects every base, observed and resolved revision referenced by a scoped conflict.
func memoryFileConflictLookup(p projectID) bson.D {
	fileKey := bson.D{{Key: "$concat", Value: bson.A{"$machine", "/", "$path"}}}
	resolved := bson.D{{Key: "$ifNull", Value: bson.A{"$resolved_version", 0}}}
	expr := bson.D{{Key: "$and", Value: bson.A{
		bson.D{{Key: "$eq", Value: bson.A{fileKey, "$$key"}}},
		bson.D{{Key: "$in", Value: bson.A{"$$version", bson.A{"$base_version", "$observed_version", resolved}}}},
	}}}
	filter := append(projectTaskFilter(p), bson.E{Key: "$expr", Value: expr})
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: filter}},
		{{Key: "$limit", Value: 1}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}}}},
	}
	vars := bson.D{{Key: "key", Value: "$_id.key"}, {Key: "version", Value: "$_id.version"}}
	return retentionLookup(memoryFileConflictCollection, "conflicts", vars, pipeline)
}
