// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func verifyMySQLMongoOriginalDelivery(ctx context.Context, db *mongo.Database, source executionstorage.MySQLMongoProjectSnapshot) (string, error) {
	if source.OriginalDeliverySHA == "" {
		return "", nil
	}
	expected := make(map[string]executionstorage.MySQLReverseStageRow, source.Plan.Counts.MRRepositoryAnchors)
	for _, row := range source.OriginalDeliveryRows {
		if row.Table == "repositories" {
			expected[row.Values[0].(string)] = row
		}
	}
	digest, err := digestMySQLMongoOriginalRepositories(ctx, db, len(expected), func(doc repositoryDoc) error {
		row, ok := expected[doc.ID]
		if !ok || doc.ProjectID != row.Values[1] || doc.Name != row.Values[2] ||
			!sameMySQLMongoJSON(doc.Payload, row.Values[3].(json.RawMessage)) {
			return errors.New("MongoDB handoff repository differs from the complete frozen original definition")
		}
		delete(expected, doc.ID)
		return nil
	})
	if err != nil {
		return "", err
	}
	if len(expected) != 0 {
		return "", errors.New("MongoDB handoff is missing a frozen original repository")
	}
	return digest, nil
}

func digestMySQLMongoOriginalRepositories(ctx context.Context, db *mongo.Database, count int, check func(repositoryDoc) error) (string, error) {
	if err := requireEmptyMySQLMongoCollection(ctx, db.Collection(mrDeliveryStates)); err != nil {
		return "", errors.New("MongoDB historical delivery handoff requires an empty native MR ledger")
	}
	hash := sha256.New()
	writer := json.NewEncoder(hash)
	seen := 0
	scope := errors.New("MongoDB original repository census differs from the verified stage")
	err := walkMongoReverseDocuments(ctx, db, repositoryEntries, bson.D{}, func(raw bson.Raw) error {
		if seen == count {
			return scope
		}
		seen++
		if err := requireMongoReverseFields(raw, "frozen original repository", "_id", "project_id", "name", "payload"); err != nil {
			return err
		}
		var doc repositoryDoc
		if err := bson.Unmarshal(raw, &doc); err != nil {
			return err
		}
		if check != nil {
			if err := check(doc); err != nil {
				return err
			}
		}
		return writer.Encode([]byte(raw))
	})
	if err != nil {
		return "", err
	}
	if seen != count {
		return "", scope
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}
