// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"reflect"
	"strings"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

type mongoReturnFileRows struct {
	conflicts map[memoryFileConflictID]memoryFileConflict
	projects  map[projectID]bool
	revisions map[memoryRevisionID]bool
	keys      map[projectID]bool
	legacy    int64
}

// StagePostgresReturnFiles stages the authenticated candidates, pins and portable file receipts.
func (s *Store) StagePostgresReturnFiles(ctx context.Context, targetID string, source storage.MongoReturnFiles) (storage.MongoReturnDataStage, error) {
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
		return s.stageMongoReturnFiles(ctx, wanted, source)
	})
}

func (s *Store) stageMongoReturnFiles(ctx context.Context, wanted storage.MongoReturnReservation, source storage.MongoReturnFiles) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.Memory == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return memory before staging file history.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	write := gate.Files == nil
	if write {
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
	}
	rows := mongoReturnFileRows{conflicts: make(map[memoryFileConflictID]memoryFileConflict), projects: make(map[projectID]bool),
		revisions: make(map[memoryRevisionID]bool), keys: make(map[projectID]bool)}
	if err := s.walkMongoReturnFileConflicts(ctx, wanted.Tenant, source, &rows, write); err != nil {
		return empty, err
	}
	pins, err := s.projectMongoReturnFilePins(ctx, wanted.Tenant, source.Pins, &rows)
	if err != nil {
		return empty, err
	}
	knowledgeReceipts, err := s.stageMongoReturnFileReceipts(ctx, wanted.Tenant, source.Receipts, &rows, write)
	if err != nil {
		return empty, err
	}
	receipt, err := mongoReturnFilesReceipt(gate.Memory.Deferred, rows, int64(len(pins)), int64(len(source.Receipts)), knowledgeReceipts)
	if err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	collections := []string{memoryFilePinCollection}
	documents := map[string][]any{memoryFilePinCollection: pins}
	if !write {
		if !maps.Equal(gate.Files.Copied, receipt.Copied) || !maps.Equal(gate.Files.Deferred, receipt.Deferred) {
			return empty, fault("TARGET_MISMATCH", "The MongoDB return file receipt differs from the verified source.")
		}
		return result, s.checkMongoReturnRows(ctx, collections, documents)
	}
	return result, s.writeMongoReturnRows(ctx, gate, "files", collections, documents, receipt)
}

func (s *Store) walkMongoReturnFileConflicts(ctx context.Context, tenant string, source storage.MongoReturnFiles,
	rows *mongoReturnFileRows, write bool) (resultErr error) {
	stream, err := source.Open(ctx)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, stream.Close()) }()
	for stream.Next() {
		conflict, err := stream.Conflict()
		if err != nil {
			clear(conflict.Incoming)
			return err
		}
		if err := s.stageMongoReturnFileConflict(ctx, tenant, conflict, rows, write); err != nil {
			return err
		}
	}
	if err := stream.Err(); err != nil {
		return err
	}
	if int64(len(rows.conflicts)) != source.Source.Rows[memoryFileConflictCollection] {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return conflict count differs from the verified source.")
	}
	return s.checkMongoReturnRowCount(ctx, memoryFileConflictCollection, bson.D{}, int64(len(rows.conflicts)))
}

func (s *Store) stageMongoReturnFileConflict(ctx context.Context, tenant string, source storage.MongoReturnFileConflict,
	rows *mongoReturnFileRows, write bool) error {
	defer clear(source.Incoming)
	p := projectID{Tenant: tenant, Project: source.Project}
	id := memoryFileConflictID{Project: p, Reference: source.ID}
	row := memoryFileConflict{ID: id, Candidate: memoryFileCandidate{Machine: source.Machine, Path: source.LogicalPath,
		Base: source.BaseVersion, Observed: source.ObservedVersion, Digest: source.IncomingDigest, CreatedBy: source.CreatedBy,
		CreatedAt:  source.CreatedAt.UTC(),
		Resolution: source.Resolution}, ResolvedVersion: source.ResolvedVersion, ResolvedBy: source.ResolvedBy}
	if source.ResolvedAt != nil {
		at := source.ResolvedAt.UTC()
		row.ResolvedAt = &at
	}
	if _, seen := rows.conflicts[id]; seen || !row.validState(p) || row.Candidate.CreatedBy != archiveOwner ||
		(row.ResolvedAt != nil && row.ResolvedBy != archiveOwner) ||
		(source.BoundBaseVersion != 0 && source.BoundBaseVersion != source.BaseVersion) ||
		!utf8.Valid(source.Incoming) || bytes.IndexByte(source.Incoming, 0) >= 0 ||
		len(source.Incoming) > maxRuntimeMemoryBytes || bytesDigest(source.Incoming) != source.IncomingDigest {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid file conflict.")
	}
	if err := s.checkMongoReturnFileProject(ctx, p, rows); err != nil {
		return err
	}
	if !rows.keys[p] {
		if err := s.stageMongoReturnContentKey(ctx, p, write); err != nil {
			return err
		}
		rows.keys[p] = true
	}
	address := memoryKey(p, row.ref().Address())
	for _, version := range []int{source.BoundBaseVersion, source.ObservedVersion, source.ResolvedVersion} {
		if version != 0 {
			if err := s.checkMongoReturnFileRevision(ctx, memoryRevisionID{Memory: address, Version: version}, rows); err != nil {
				return err
			}
		}
	}
	rows.conflicts[id] = row
	return s.storeMongoReturnFileConflict(ctx, row, source.Incoming, write)
}

func (s *Store) checkMongoReturnFileProject(ctx context.Context, p projectID, rows *mongoReturnFileRows) error {
	if rows.projects[p] {
		return nil
	}
	if err := s.checkMongoReturnMemoryReference(ctx, projectCollection, p); err != nil {
		return err
	}
	owner := agentID{Tenant: p.Tenant, Actor: archiveOwner}
	filter := bson.D{{Key: "_id", Value: owner}, {Key: "owner", Value: true}}
	err := s.db.Collection(agentCollection).FindOne(ctx, filter).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return mongoReturnCoreMismatch(agentCollection)
	}
	if err == nil {
		rows.projects[p] = true
	}
	return err
}

func (s *Store) checkMongoReturnFileRevision(ctx context.Context, id memoryRevisionID, rows *mongoReturnFileRows) error {
	if rows.revisions[id] {
		return nil
	}
	if err := s.checkMongoReturnMemoryReference(ctx, memoryRevisionCollection, id); err != nil {
		return err
	}
	rows.revisions[id] = true
	return nil
}

func (s *Store) storeMongoReturnFileConflict(ctx context.Context, row memoryFileConflict, body []byte, write bool) error {
	p, coll := row.ID.Project, s.db.Collection(memoryFileConflictCollection)
	if write {
		binding, err := memoryFileCandidateBinding(row.ID.Reference, row.Candidate)
		if err != nil {
			return err
		}
		row.Candidate.Incoming, err = s.contentKeys.Seal(planContentNamespace(p), p.Project, binding, body)
		if err != nil {
			return err
		}
		_, err = coll.InsertOne(ctx, row)
		if mongo.IsDuplicateKeyError(err) {
			return mongoReturnCoreMismatch(memoryFileConflictCollection)
		}
		return err
	}
	var actual memoryFileConflict
	err := coll.FindOne(ctx, bson.D{{Key: "_id", Value: row.ID}}).Decode(&actual)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return mongoReturnCoreMismatch(memoryFileConflictCollection)
	}
	if err != nil {
		return err
	}
	key, err := storage.ContentEnvelopeKeyID(actual.Candidate.Incoming)
	if err != nil || key != s.contentKeys.ActiveID() {
		return mongoReturnCoreMismatch(memoryFileConflictCollection)
	}
	plaintext, err := openStoredMemoryFileCandidate(s.contentKeys, actual)
	defer clear(plaintext)
	actual.Candidate.Incoming = nil
	actual.Candidate.CreatedAt = actual.Candidate.CreatedAt.UTC()
	if actual.ResolvedAt != nil {
		at := actual.ResolvedAt.UTC()
		actual.ResolvedAt = &at
	}
	if err != nil || !bytes.Equal(plaintext, body) || !reflect.DeepEqual(actual, row) {
		return mongoReturnCoreMismatch(memoryFileConflictCollection)
	}
	return nil
}

func (s *Store) projectMongoReturnFilePins(ctx context.Context, tenant string, pins []storage.MongoReturnFilePin,
	rows *mongoReturnFileRows) ([]any, error) {
	docs := make([]any, 0, len(pins))
	seen := make(map[memoryRevisionID]bool, len(pins))
	for _, pin := range pins {
		p := projectID{Tenant: tenant, Project: pin.Project}
		machine, path, ok := strings.Cut(pin.Key, "/")
		file := storage.MemoryFileRef{Project: p.Project, Machine: machine, LogicalPath: path, Version: pin.Version}
		id := memoryRevisionID{Memory: memoryKey(p, file.Address()), Version: pin.Version}
		legacy := pin.PinnedBy == "" && pin.PinnedAt.IsZero()
		if !ok || seen[id] || !validMemoryFile(storage.ProjectKey{Tenant: tenant, Project: p.Project}, file) || pin.Version < 1 ||
			(!legacy && (pin.PinnedBy != archiveOwner || pin.PinnedAt.IsZero())) {
			return nil, fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid file pin.")
		}
		if err := s.checkMongoReturnFileProject(ctx, p, rows); err != nil {
			return nil, err
		}
		if err := s.checkMongoReturnFileRevision(ctx, id, rows); err != nil {
			return nil, err
		}
		seen[id] = true
		if legacy {
			rows.legacy++
		}
		at := pin.PinnedAt.UTC()
		docs = append(docs, archivedMemoryFilePin{ID: id, PinnedAt: at, PinnedBy: pin.PinnedBy})
	}
	return docs, nil
}
