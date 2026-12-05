// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"time"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

type mongoReturnMemoryHead struct {
	Archive archivedMemoryHead      `bson:",inline"`
	Search  *memorySearchProjection `bson:"search,omitempty"`
}

type mongoReturnMemoryStamp struct {
	Project projectID
	Version int
	Author  string
	Created time.Time
}

type mongoReturnMemoryRows struct {
	tombstones    map[memoryID]storage.MongoReturnMemoryTombstone
	boundaries    map[memoryID]bool
	versions      map[memoryID]int
	writeEvidence memoryWriteArchiveEvidence
	projects      map[projectID]bool
	agents        map[agentID]bool
	tasks         map[taskID]bool
	heads         []any
	copied        map[string]int64
}

// StagePostgresReturnMemory re-encrypts revisions and rebuilds visibility and search behind the target fence.
func (s *Store) StagePostgresReturnMemory(ctx context.Context, targetID string, source storage.MongoReturnMemory) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	if s.contentKeys == nil {
		return empty, fault("VALIDATION", "The MongoDB return destination requires its content keyring.")
	}
	frozen := source.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: source.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, frozen.CutoverID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnMemory(ctx, wanted, source)
	})
}

func (s *Store) stageMongoReturnMemory(ctx context.Context, wanted storage.MongoReturnReservation,
	source storage.MongoReturnMemory) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.Documents == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return documents before staging protected memory.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	write := gate.Memory == nil
	if write {
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
	}
	rows, err := newMongoReturnMemoryRows(wanted.Tenant, source.Tombstones)
	if err != nil {
		return empty, err
	}
	if err := s.walkMongoReturnMemory(ctx, wanted.Tenant, source, &rows, write); err != nil {
		return empty, err
	}
	if err := s.stageMongoReturnMemoryReceipts(ctx, wanted.Tenant, source.Receipts, &rows, write); err != nil {
		return empty, err
	}
	receipt, err := mongoReturnMemoryReceipt(gate.Documents.Deferred, rows, len(source.Receipts))
	if err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	documents := map[string][]any{memoryHeadCollection: rows.heads}
	collections := []string{memoryHeadCollection}
	if !write {
		if !maps.Equal(gate.Memory.Copied, receipt.Copied) || !maps.Equal(gate.Memory.Deferred, receipt.Deferred) {
			return empty, fault("TARGET_MISMATCH", "The MongoDB return memory receipt differs from the verified source.")
		}
		return result, s.checkMongoReturnRows(ctx, collections, documents)
	}
	return result, s.writeMongoReturnRows(ctx, gate, "memory", collections, documents, receipt)
}

func newMongoReturnMemoryRows(tenant string, tombstones []storage.MongoReturnMemoryTombstone) (mongoReturnMemoryRows, error) {
	rows := mongoReturnMemoryRows{tombstones: make(map[memoryID]storage.MongoReturnMemoryTombstone, len(tombstones)),
		boundaries: make(map[memoryID]bool), versions: make(map[memoryID]int), writeEvidence: newMemoryWriteArchiveEvidence(),
		projects: make(map[projectID]bool), agents: make(map[agentID]bool), tasks: make(map[taskID]bool),
		copied: map[string]int64{"memory_revisions": 0, "memory_heads": 0, "memory_tombstones": 0, "memory_search_projection": 0}}
	for _, deletion := range tombstones {
		p := storage.ProjectKey{Tenant: tenant, Project: deletion.Project}
		id := memoryKey(keyForProject(p), deletion.MemoryRef)
		if _, found := rows.tombstones[id]; found || !validRuntimeMemoryRef(p, deletion.MemoryRef) ||
			deletion.Version != 0 || deletion.ThroughVersion < 1 || deletion.DeletedAt.IsZero() || !identifier.MatchString(deletion.DeletedBy) {
			return rows, fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid memory retirement boundary.")
		}
		rows.tombstones[id] = deletion
	}
	return rows, nil
}

func (s *Store) walkMongoReturnMemory(ctx context.Context, tenant string, source storage.MongoReturnMemory, rows *mongoReturnMemoryRows,
	write bool) (resultErr error) {
	stream, err := source.Open(ctx)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, stream.Close()) }()
	for stream.Next() {
		record, err := stream.Memory()
		if err != nil {
			clear(record.Body)
			return err
		}
		if err := s.stageMongoReturnMemoryRevision(ctx, tenant, record, rows, write); err != nil {
			return err
		}
	}
	if err := stream.Err(); err != nil {
		return err
	}
	if rows.copied["memory_revisions"] != source.Source.Rows["memory_entries"] ||
		rows.copied["memory_tombstones"] != source.Source.Rows["memory_tombstones"] || len(rows.heads) != len(rows.versions) ||
		int64(len(rows.boundaries)) != rows.copied["memory_tombstones"] {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return memory counts do not match the verified source.")
	}
	return s.checkMongoReturnRowCount(ctx, memoryRevisionCollection, bson.D{}, rows.copied["memory_revisions"])
}

func (s *Store) stageMongoReturnMemoryRevision(ctx context.Context, tenant string, record storage.MongoReturnMemoryRevision,
	rows *mongoReturnMemoryRows, write bool) error {
	defer clear(record.Body)
	p := storage.ProjectKey{Tenant: tenant, Project: record.Project}
	id := memoryKey(keyForProject(p), record.MemoryRef)
	last := rows.versions[id]
	if !validRuntimeMemoryRef(p, record.MemoryRef) || record.Version <= last || (id.Scope != "file" && record.Version-1 != last) ||
		record.Created.IsZero() || !identifier.MatchString(record.Author) || !utf8.Valid(record.Body) || bytes.IndexByte(record.Body, 0) >= 0 ||
		len(record.Body) > maxRuntimeMemoryBytes || (len(record.Body) == 0 && id.Scope != "file") {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid memory revision.")
	}
	tombstone := rows.tombstones[id]
	if err := s.checkMongoReturnMemoryReferences(ctx, id, record.Author, rows, write); err != nil {
		return err
	}
	rows.versions[id] = record.Version
	rows.writeEvidence.add(memoryRevisionID{Memory: id, Version: record.Version}, record.Author, record.Created)
	if tombstone.ThroughVersion == record.Version {
		rows.boundaries[id] = true
	}
	revision := memoryRevision{ID: memoryRevisionID{Memory: id, Version: record.Version}, Author: record.Author,
		Created: record.Created.UTC(), Size: len(record.Body)}
	if err := s.storeMongoReturnMemoryRevision(ctx, revision, record.Body, write); err != nil {
		return err
	}
	rows.copied["memory_revisions"]++
	if !record.Current {
		return nil
	}
	return s.projectMongoReturnMemoryHead(ctx, revision, record.Body, tombstone, rows)
}

func (s *Store) checkMongoReturnMemoryReferences(ctx context.Context, id memoryID, author string, rows *mongoReturnMemoryRows, write bool) error {
	if !rows.projects[id.Project] {
		if err := s.checkMongoReturnMemoryReference(ctx, projectCollection, id.Project); err != nil {
			return err
		}
		if err := s.stageMongoReturnContentKey(ctx, id.Project, write); err != nil {
			return err
		}
		rows.projects[id.Project] = true
	}
	for _, actor := range []string{author, id.Owner} {
		if err := s.checkMongoReturnMemoryAgent(ctx, id.Project.Tenant, actor, rows); err != nil {
			return err
		}
	}
	task := taskID{Scope: id.Project, Task: id.Task}
	if task.Task != "" && !rows.tasks[task] {
		if err := s.checkMongoReturnMemoryReference(ctx, taskCollection, task); err != nil {
			return err
		}
		rows.tasks[task] = true
	}
	return nil
}

func (s *Store) checkMongoReturnMemoryAgent(ctx context.Context, tenant, actor string, rows *mongoReturnMemoryRows) error {
	id := agentID{Tenant: tenant, Actor: actor}
	if actor == "" || rows.agents[id] {
		return nil
	}
	if err := s.checkMongoReturnMemoryReference(ctx, agentCollection, id); err != nil {
		return err
	}
	rows.agents[id] = true
	return nil
}

func (s *Store) checkMongoReturnMemoryReference(ctx context.Context, collection string, id any) error {
	err := s.db.Collection(collection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return mongoReturnCoreMismatch(collection)
	}
	return err
}

func (s *Store) storeMongoReturnMemoryRevision(ctx context.Context, revision memoryRevision, content []byte, write bool) error {
	p := revision.ID.Memory.Project
	binding, err := memoryContentBinding(revision.ID, revision.Author, revision.Created)
	if err != nil {
		return err
	}
	namespace := planContentNamespace(p)
	collection := s.db.Collection(memoryRevisionCollection)
	if write {
		revision.Content, err = s.contentKeys.Seal(namespace, p.Project, binding, content)
		if err != nil {
			return err
		}
		_, err = collection.InsertOne(ctx, revision)
		if mongo.IsDuplicateKeyError(err) {
			return mongoReturnCoreMismatch(memoryRevisionCollection)
		}
		return err
	}
	var actual memoryRevision
	err = collection.FindOne(ctx, bson.D{{Key: "_id", Value: revision.ID}}).Decode(&actual)
	if errors.Is(err, mongo.ErrNoDocuments) || (err == nil && (actual.ID != revision.ID || actual.Author != revision.Author ||
		!actual.Created.Equal(revision.Created) || actual.Size != revision.Size || len(actual.Content) > actual.Size+128)) {
		return mongoReturnCoreMismatch(memoryRevisionCollection)
	}
	if err != nil {
		return err
	}
	key, err := storage.ContentEnvelopeKeyID(actual.Content)
	if err != nil || key != s.contentKeys.ActiveID() {
		return mongoReturnCoreMismatch(memoryRevisionCollection)
	}
	body, err := s.contentKeys.Open(namespace, p.Project, binding, actual.Content)
	defer clear(body)
	if err != nil || !bytes.Equal(body, content) {
		return mongoReturnCoreMismatch(memoryRevisionCollection)
	}
	return nil
}

func (s *Store) projectMongoReturnMemoryHead(ctx context.Context, revision memoryRevision, body []byte,
	tombstone storage.MongoReturnMemoryTombstone, rows *mongoReturnMemoryRows) error {
	id := revision.ID.Memory
	head := memoryHead{ID: id, Version: revision.ID.Version, Retired: tombstone.ThroughVersion, Author: revision.Author, Updated: revision.Created.Truncate(time.Millisecond)}
	if !head.valid() || (head.Retired > 0 && !rows.boundaries[id]) {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return memory retirement boundary has no matching revision.")
	}
	projected := mongoReturnMemoryHead{Archive: archivedMemoryHead{Head: head, DeletedBy: tombstone.DeletedBy}}
	if head.Retired > 0 {
		if err := s.checkMongoReturnMemoryAgent(ctx, id.Project.Tenant, tombstone.DeletedBy, rows); err != nil {
			return err
		}
		projected.Archive.DeletedAt = tombstone.DeletedAt.UTC().Truncate(time.Millisecond)
		projected.Archive.DeletedSubmillis = timelineRemainder(tombstone.DeletedAt)
		rows.copied["memory_tombstones"]++
	}
	if memorySearchable(id.Scope) && head.Version > head.Retired {
		key, err := s.memorySearchKey(id.Project)
		if err != nil {
			return err
		}
		search := key.project(string(body), head.Version)
		clear(key.Secret)
		projected.Search = &search
		rows.copied["memory_search_projection"]++
	}
	rows.heads = append(rows.heads, projected)
	rows.copied["memory_heads"]++
	return nil
}

func mongoReturnMemoryReceipt(previous map[string]int64, rows mongoReturnMemoryRows, receiptCount int) (mongoReturnDataReceipt, error) {
	receipts := int64(receiptCount)
	if previous["memory_entries"] != rows.copied["memory_revisions"] || previous["memory_tombstones"] != rows.copied["memory_tombstones"] ||
		previous["command_receipts"] < receipts {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return memory counts do not match the verified source.")
	}
	deferred := maps.Clone(previous)
	delete(deferred, "memory_entries")
	delete(deferred, "memory_tombstones")
	delete(deferred, "memory_search_projection") // Source search terms are derived again with the target key.
	if remaining := deferred["command_receipts"] - receipts; remaining > 0 {
		deferred["command_receipts"] = remaining
	} else {
		delete(deferred, "command_receipts")
	}
	rows.copied["memory_command_receipts"] = receipts
	return mongoReturnDataReceipt{Copied: rows.copied, Deferred: deferred}, nil
}
