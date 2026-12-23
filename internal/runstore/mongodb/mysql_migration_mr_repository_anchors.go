// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Stage and independent verify run this in the same isolated snapshot as the
// candidate's ordinary native proof. The candidate DBA prepares repository
// anchors. Neither the staging nor the verifier role can change them.
func verifyMySQLMongoMRRepositoryAnchors(ctx context.Context, db *mongo.Database, history executionstorage.MySQLMongoProjectHistory) error {
	if history.MRVersion != executionstorage.MySQLMongoMRRepositoryAnchorsVersion {
		return nil
	}
	if err := requireEmptyMySQLMongoCollection(ctx, db.Collection(mrDeliveryStates)); err != nil {
		return errors.New("MongoDB MR repository anchors require an empty native MR ledger")
	}
	repositories := db.Collection(repositoryEntries)
	want := int64(len(history.MRRepositoryAnchors))
	count, err := repositories.CountDocuments(ctx, bson.D{}, options.Count().SetLimit(want+1))
	if err != nil || count != want {
		return errors.New("MongoDB candidate repository roster differs from its verified MR repository anchors")
	}
	for batch := range slices.Chunk(history.MRRepositoryAnchors, projectReadBatchSize) {
		if err := verifyMySQLMongoMRRepositoryBatch(ctx, repositories, batch); err != nil {
			return err
		}
	}
	return nil
}

func verifyMySQLMongoMRRepositoryBatch(ctx context.Context, collection *mongo.Collection, batch []executionstorage.MySQLMongoMRRepositoryAnchor) error {
	expected := make(map[string]executionstorage.MySQLMongoMRRepositoryAnchor, len(batch))
	ids := make([]string, 0, len(batch))
	for _, anchor := range batch {
		ids = append(ids, anchor.RepositoryID)
		expected[anchor.RepositoryID] = anchor
	}
	cursor, err := collection.Find(ctx, idFilter(bson.M{"$in": ids}), options.Find().SetCollation(&options.Collation{Locale: "simple"}))
	if err != nil {
		return err
	}
	var docs []repositoryDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return err
	}
	conflict := errors.New("MongoDB candidate repository ownership or hosted coordinates differ from the frozen source")
	if len(docs) != len(batch) {
		return conflict
	}
	for _, doc := range docs {
		var repo domain.Repository
		anchor, found := expected[doc.ID]
		if !found || doc.ProjectID != anchor.ProjectID || json.Unmarshal(doc.Payload, &repo) != nil || !anchor.MatchesRepository(repo) {
			return conflict
		}
	}
	return nil
}
