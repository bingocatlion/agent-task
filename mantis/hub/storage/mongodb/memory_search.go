// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/sha256"
	"errors"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

const memorySearchBatchSize = 32

type memorySearchKey struct {
	ID     string
	Tag    [sha256.Size]byte
	Secret []byte
}

type memorySearchProjection struct {
	Version  int      `bson:"version"`
	KeyID    string   `bson:"key_id"`
	KeyTag   []byte   `bson:"key_tag"`
	Complete bool     `bson:"complete"`
	Terms    [][]byte `bson:"terms"`
}

// memorySearchable limits the persisted projection to the ordinary shared scopes.
func memorySearchable(scope string) bool { return scope == "project" || scope == "task" }

// memorySearchKey derives the current project's separate search key and its comparison tag.
func (s *Store) memorySearchKey(p projectID) (memorySearchKey, error) {
	if s.contentKeys == nil {
		return memorySearchKey{}, fault("VALIDATION", "MongoDB memory storage requires an explicit shared content keyring.")
	}
	secret, err := s.contentKeys.MemorySearchKey(planContentNamespace(p), p.Project)
	if err != nil {
		return memorySearchKey{}, err
	}
	return memorySearchKey{ID: s.contentKeys.ActiveID(), Tag: sha256.Sum256(secret), Secret: secret}, nil
}

// project records the token set and the revision and keyring identity it represents.
func (key memorySearchKey) project(body string, version int) memorySearchProjection {
	tokens, complete := storage.MemorySearchTrigrams(key.Secret, body)
	return memorySearchProjection{Version: version, KeyID: key.ID, KeyTag: key.Tag[:], Complete: complete, Terms: tokens}
}

// withMemorySearchCandidates keeps all heads that cannot safely use the current projection.
func (s *Store) withMemorySearchCandidates(query bson.D, p projectID, f storage.MemoryCatalogFilter) (bson.D, error) {
	length := utf8.RuneCountInString(f.SearchText)
	if s.contentKeys == nil || length < 3 || length > 256 || (f.Scope != "" && !memorySearchable(f.Scope)) {
		return query, nil
	}
	key, err := s.memorySearchKey(p)
	if err != nil {
		return nil, err
	}
	defer clear(key.Secret)
	terms, _ := storage.MemorySearchTrigrams(key.Secret, f.SearchText)
	branches := bson.A{
		bson.D{{Key: "_id.scope", Value: bson.D{{Key: "$nin", Value: bson.A{"project", "task"}}}}},
		bson.D{{Key: "search.key_id", Value: bson.D{{Key: "$ne", Value: key.ID}}}},
		bson.D{{Key: "search.key_tag", Value: bson.D{{Key: "$ne", Value: key.Tag[:]}}}},
		bson.D{{Key: "search.complete", Value: bson.D{{Key: "$ne", Value: true}}}},
		bson.D{{Key: "$expr", Value: bson.D{{Key: "$ne", Value: bson.A{"$search.version", "$version"}}}}},
		bson.D{{Key: "search.terms", Value: bson.D{{Key: "$exists", Value: false}}}},
		bson.D{{Key: "search.terms", Value: bson.D{{Key: "$all", Value: terms}}}},
	}
	return append(query, bson.E{Key: "$or", Value: branches}), nil
}

// RebuildRuntimeMemorySearch restores all current shared projections under the Owner's project fence.
func (s *Store) RebuildRuntimeMemorySearch(ctx context.Context, key storage.ProjectKey, token string) (storage.MemorySearchIndexReport, error) {
	return s.RebuildRuntimeMemorySearchWithReceipt(ctx, key, token, "")
}

func (s *Store) RebuildRuntimeMemorySearchWithReceipt(ctx context.Context, key storage.ProjectKey, token, request string) (storage.MemorySearchIndexReport, error) {
	var zero storage.MemorySearchIndexReport
	if !validProjectKey(key) {
		return zero, fault("VALIDATION", "A valid project is required.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	in := storage.MemorySearchRebuild{Project: key.Project, RequestID: request}
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(key), request, func(ctx context.Context, _ bool) (storage.MemorySearchIndexReport, error) {
		actor, p, err := s.fenceOwnerProject(ctx, key, token)
		if err != nil {
			return zero, err
		}
		return in.Record(ctx, credentialReceipts{s, key.Tenant}, func() (storage.MemorySearchIndexReport, error) {
			secret, err := s.memorySearchKey(p.ID)
			if err != nil {
				return zero, err
			}
			defer clear(secret.Secret)
			if err := s.verifyRegisteredContentKeys(ctx, planContentKeyCollection, planContentNamespace(p.ID), p.ID); err != nil {
				return zero, err
			}
			indexed, err := s.rebuildMemoryHeads(ctx, p.ID, actor, secret)
			report := storage.MemorySearchIndexReport{Project: key.Project, Generation: p.EventCursor, Indexed: indexed}
			if err == nil && request != "" {
				err = s.appendLeaseEvent(ctx, &p, "", actor.ID, storage.MemorySearchRebuiltEvent, "")
			}
			return report, err
		})
	})
}

// rebuildMemoryHeads decrypts the authoritative snapshot and batches updates to its projections.
func (s *Store) rebuildMemoryHeads(ctx context.Context, p projectID, actor storage.RuntimeActor, key memorySearchKey) (int, error) {
	query := append(projectTaskFilter(p), memoryVisibleFilter(), bson.E{Key: "_id.scope",
		Value: bson.D{{Key: "$in", Value: bson.A{"project", "task"}}}})
	coll := s.db.Collection(memoryHeadCollection)
	cursor, err := coll.Find(ctx, query, memoryHeadOptions().SetBatchSize(memorySearchBatchSize))
	if err != nil {
		return 0, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	verified := make(map[string]bool)
	batch := make([]mongo.WriteModel, 0, memorySearchBatchSize)
	var prior *storage.MemoryCatalogAnchor
	indexed := 0
	for cursor.Next(ctx) {
		var head memoryHead
		if err := cursor.Decode(&head); err != nil {
			return 0, err
		}
		if !memorySearchable(head.ID.Scope) {
			return 0, errors.New("MongoDB memory projection encountered a private or backup scope")
		}
		if err := checkCatalogHead(p, actor, storage.MemoryCatalogFilter{}, head, prior); err != nil {
			return 0, err
		}
		position := head.anchor()
		prior = &position
		record, err := s.readCatalogMemory(ctx, head, verified)
		if err != nil {
			return 0, err
		}
		projection := key.project(record.Body, record.Version)
		if projection.Complete {
			indexed++
		}
		filter := bson.D{{Key: "_id", Value: head.ID}, {Key: "version", Value: projection.Version}}
		update := bson.D{{Key: "$set", Value: bson.D{{Key: "search", Value: projection}}}}
		batch = append(batch, mongo.NewUpdateOneModel().SetFilter(filter).SetUpdate(update))
		if len(batch) == memorySearchBatchSize {
			if err := writeMemorySearchBatch(ctx, coll, batch); err != nil {
				return 0, err
			}
			clear(batch)
			batch = batch[:0]
		}
	}
	if err := cursor.Err(); err != nil {
		return 0, err
	}
	return indexed, writeMemorySearchBatch(ctx, coll, batch)
}

// writeMemorySearchBatch ensures every projection was attached to its expected head.
func writeMemorySearchBatch(ctx context.Context, coll *mongo.Collection, batch []mongo.WriteModel) error {
	if len(batch) == 0 {
		return nil
	}
	result, err := coll.BulkWrite(ctx, batch)
	if err == nil && result.MatchedCount != int64(len(batch)) {
		return errors.New("MongoDB memory heads changed while rebuilding search")
	}
	return err
}
