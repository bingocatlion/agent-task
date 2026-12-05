// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"crypto/hmac"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

type mongoReturnDocumentRows struct {
	metadata map[documentID]storage.DocumentMeta
	versions map[documentID]int
	projects map[projectID]bool
	scopes   map[storage.DocumentScope]bool
	authors  map[agentID]bool
}

// StagePostgresReturnDocuments re-encrypts protected revisions and retains original write receipts in the frozen target.
func (s *Store) StagePostgresReturnDocuments(ctx context.Context, targetID string, declared storage.MongoReturnDocuments) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	if s.contentKeys == nil {
		return empty, fault("VALIDATION", "The MongoDB return destination requires its content keyring.")
	}
	frozen := declared.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: declared.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, frozen.CutoverID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnDocuments(ctx, wanted, declared)
	})
}

func (s *Store) stageMongoReturnDocuments(ctx context.Context, wanted storage.MongoReturnReservation,
	declared storage.MongoReturnDocuments) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.History == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return task history before staging protected documents.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	write := gate.Documents == nil
	if write {
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
	}
	rows := mongoReturnDocumentRows{metadata: make(map[documentID]storage.DocumentMeta), versions: make(map[documentID]int),
		projects: make(map[projectID]bool), scopes: make(map[storage.DocumentScope]bool), authors: make(map[agentID]bool)}
	if err := s.walkMongoReturnDocuments(ctx, wanted.Tenant, declared, &rows, write); err != nil {
		return empty, err
	}
	if err := s.stageMongoReturnDocumentReceipts(ctx, wanted.Tenant, declared.Receipts, rows.metadata, write); err != nil {
		return empty, err
	}
	receipt, err := mongoReturnDocumentsReceipt(gate.History.Deferred, rows, len(declared.Receipts))
	if err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	if !write {
		if !maps.Equal(gate.Documents.Copied, receipt.Copied) || !maps.Equal(gate.Documents.Deferred, receipt.Deferred) {
			return empty, fault("TARGET_MISMATCH", "The MongoDB return document receipt differs from the verified source.")
		}
		return result, nil
	}
	return result, s.writeMongoReturnRows(ctx, gate, "documents", nil, nil, receipt)
}

func (s *Store) walkMongoReturnDocuments(ctx context.Context, tenant string, declared storage.MongoReturnDocuments,
	rows *mongoReturnDocumentRows, write bool) (resultErr error) {
	source, err := declared.Open(ctx)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, source.Close()) }()
	for source.Next() {
		document, err := source.Document()
		if err != nil {
			clear(document.Content)
			return err
		}
		if err := s.stageMongoReturnDocument(ctx, tenant, document, rows, write); err != nil {
			return err
		}
	}
	if err := source.Err(); err != nil {
		return err
	}
	if int64(len(rows.metadata)) != declared.Source.Rows[planDocumentCollection] {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return document count differs from the verified source.")
	}
	return s.checkMongoReturnRowCount(ctx, planDocumentCollection, bson.D{}, int64(len(rows.metadata)))
}

func (s *Store) stageMongoReturnDocument(ctx context.Context, tenant string, document storage.Document, rows *mongoReturnDocumentRows, write bool) error {
	defer clear(document.Content)
	project := projectID{Tenant: tenant, Project: document.Project}
	id := documentKey(project, document.DocumentRef)
	meta := document.DocumentMeta
	base := id
	base.Version = 0
	if !validDocumentScope(storage.ProjectKey{Tenant: tenant, Project: project.Project}, meta.DocumentScope) ||
		!validDocumentRevision(project, documentRevision{ID: id, Meta: meta}) ||
		meta.Size != len(document.Content) || len(meta.MediaType) > 128 || !storage.ValidTaskText(meta.MediaType) ||
		strings.ContainsAny(meta.MediaType, "\r\n") || id.Version-1 != rows.versions[base] || !identifier.MatchString(meta.Author) {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid document revision.")
	}
	if err := s.checkMongoReturnDocumentScope(ctx, project, meta, rows, write); err != nil {
		return err
	}
	meta.Created = meta.Created.UTC()
	rows.versions[base], rows.metadata[id] = id.Version, meta
	if !write {
		return s.compareMongoReturnDocument(ctx, project, meta, document.Content)
	}
	binding, err := documentContentBinding(meta)
	if err != nil {
		return err
	}
	ciphertext, err := s.contentKeys.Seal(planContentNamespace(project), project.Project, binding, document.Content)
	if err != nil {
		return err
	}
	_, err = s.db.Collection(planDocumentCollection).InsertOne(ctx, documentRevision{ID: id, Meta: meta, Content: ciphertext})
	if mongo.IsDuplicateKeyError(err) {
		return mongoReturnCoreMismatch(planDocumentCollection)
	}
	return err
}

func sameDocumentReceiptMetadata(receipt, revision storage.DocumentMeta) bool {
	receipt.Created, revision.Created = receipt.Created.UTC(), revision.Created.UTC()
	if timelineRemainder(revision.Created) == 0 {
		// An earlier imported receipt can have precision that its BSON revision did not retain.
		receipt.Created = receipt.Created.Truncate(time.Millisecond)
	}
	return receipt == revision
}

func (s *Store) checkMongoReturnDocumentScope(ctx context.Context, project projectID, meta storage.DocumentMeta,
	rows *mongoReturnDocumentRows, write bool) error {
	if !rows.projects[project] {
		err := s.db.Collection(projectCollection).FindOne(ctx, bson.D{{Key: "_id", Value: project}}).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			return mongoReturnCoreMismatch(projectCollection)
		}
		if err != nil {
			return err
		}
		if err := s.stageMongoReturnContentKey(ctx, project, write); err != nil {
			return err
		}
		rows.projects[project] = true
	}
	if !rows.scopes[meta.DocumentScope] {
		scope, _, err := s.resolveDocumentScope(ctx, project, meta.DocumentScope)
		var rejected *storage.TaskClaimError
		if errors.As(err, &rejected) || (err == nil && scope != meta.DocumentScope) {
			return mongoReturnCoreMismatch(planDocumentCollection)
		}
		if err != nil {
			return err
		}
		rows.scopes[scope] = true
	}
	author := agentID{Tenant: project.Tenant, Actor: meta.Author}
	if !rows.authors[author] {
		err := s.db.Collection(agentCollection).FindOne(ctx, bson.D{{Key: "_id", Value: author}}).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			return mongoReturnCoreMismatch(agentCollection)
		}
		if err != nil {
			return err
		}
		rows.authors[author] = true
	}
	return nil
}

func (s *Store) stageMongoReturnContentKey(ctx context.Context, project projectID, write bool) error {
	if write {
		return s.usePlanContentKey(ctx, project)
	}
	id := contentKeyID{Project: project, KeyID: s.contentKeys.ActiveID()}
	tag, err := s.contentKeys.VerificationTag(id.KeyID, planContentNamespace(project)+"\x00"+project.Project)
	if err != nil {
		return err
	}
	var key contentKeyDocument
	err = s.db.Collection(planContentKeyCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&key)
	if errors.Is(err, mongo.ErrNoDocuments) || (err == nil && !hmac.Equal(tag, key.Tag)) {
		return mongoReturnCoreMismatch(planContentKeyCollection)
	}
	return err
}

func (s *Store) compareMongoReturnDocument(ctx context.Context, project projectID, meta storage.DocumentMeta, content []byte) error {
	id := documentKey(project, meta.DocumentRef)
	var existing documentRevision
	err := s.db.Collection(planDocumentCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&existing)
	if errors.Is(err, mongo.ErrNoDocuments) || (err == nil && (existing.ID != id || existing.Meta != meta)) {
		return mongoReturnCoreMismatch(planDocumentCollection)
	}
	if err != nil {
		return err
	}
	key, err := storage.ContentEnvelopeKeyID(existing.Content)
	if err != nil || key != s.contentKeys.ActiveID() {
		return mongoReturnCoreMismatch(planDocumentCollection)
	}
	body, err := s.openPlanDocument(existing)
	defer clear(body)
	if err != nil || !bytes.Equal(body, content) {
		return mongoReturnCoreMismatch(planDocumentCollection)
	}
	return nil
}

func (s *Store) stageMongoReturnDocumentReceipts(ctx context.Context, tenant string, receipts []storage.RuntimeArchiveReceipt,
	metadata map[documentID]storage.DocumentMeta, write bool) error {
	seen := make(map[receiptID]bool, len(receipts))
	for _, receipt := range receipts {
		project := projectID{Tenant: tenant, Project: receipt.Project}
		key := projectCommandReceiptID(project, receipt.CommandKey)
		if seen[key] || !matchesMongoReturnDocumentReceipt(project, receipt, metadata) {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return document receipt does not match its original revision.")
		}
		seen[key] = true
		if err := s.storeMongoReturnResultReceipt(ctx, key, receipt.Receipt, write); err != nil {
			return err
		}
	}
	return s.checkMongoReturnRowCount(ctx, receiptCollection, bson.D{{Key: "_id.kind", Value: storage.DocumentWriteKind}}, int64(len(receipts)))
}

func matchesMongoReturnDocumentReceipt(project projectID, receipt storage.RuntimeArchiveReceipt, metadata map[documentID]storage.DocumentMeta) bool {
	if receipt.Kind != storage.DocumentWriteKind || !identifier.MatchString(receipt.RequestID) ||
		!storage.ValidSHA256(receipt.Receipt.Fingerprint) || receipt.Receipt.CredentialFingerprint != "" {
		return false
	}
	var meta storage.DocumentMeta
	if err := json.Unmarshal(receipt.Receipt.Body, &meta); err != nil {
		return false
	}
	row, found := metadata[documentKey(project, meta.DocumentRef)]
	principal := meta.Author
	if principal == archiveOwner {
		principal = "@owner"
	}
	return found && principal == receipt.Principal && sameDocumentReceiptMetadata(meta, row)
}

func (s *Store) storeMongoReturnResultReceipt(ctx context.Context, key receiptID, receipt storage.Receipt, write bool) error {
	if write {
		row := taskResultReceipt{ID: key, Fingerprint: receipt.Fingerprint, CredentialFingerprint: receipt.CredentialFingerprint,
			Count: 1, Body: receipt.Body}
		_, err := s.db.Collection(receiptCollection).InsertOne(ctx, row)
		if mongo.IsDuplicateKeyError(err) {
			return mongoReturnCoreMismatch(receiptCollection)
		}
		return err
	}
	var row taskResultReceipt
	err := s.db.Collection(receiptCollection).FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) || (err == nil && (row.ID != key || row.Count != 1 ||
		row.Fingerprint != receipt.Fingerprint || row.CredentialFingerprint != receipt.CredentialFingerprint || !bytes.Equal(row.Body, receipt.Body))) {
		return mongoReturnCoreMismatch(receiptCollection)
	}
	return err
}

func (s *Store) checkMongoReturnRowCount(ctx context.Context, name string, filter bson.D, expected int64) error {
	count, err := s.db.Collection(name).CountDocuments(ctx, filter)
	if err == nil && count != expected {
		return mongoReturnCoreMismatch(name)
	}
	return err
}

func mongoReturnDocumentsReceipt(previous map[string]int64, rows mongoReturnDocumentRows, receipts int) (mongoReturnDataReceipt, error) {
	versions, written := int64(len(rows.metadata)), int64(receipts)
	if previous["plan_documents"] != versions || previous["command_receipts"] < written {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return document counts do not match the verified source.")
	}
	deferred := make(map[string]int64, len(previous)+1)
	maps.Copy(deferred, previous)
	delete(deferred, "plan_documents")
	if remaining := deferred["command_receipts"] - written; remaining > 0 {
		deferred["command_receipts"] = remaining
	} else {
		delete(deferred, "command_receipts")
	}
	return mongoReturnDataReceipt{Copied: map[string]int64{"plan_documents": versions, "document_write_receipts": written,
		"plan_content_keys": int64(len(rows.projects))}, Deferred: deferred}, nil
}
