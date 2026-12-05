// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"maps"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func (s *Store) stageMongoReturnFileReceipts(ctx context.Context, tenant string, receipts []storage.RuntimeArchiveReceipt,
	rows *mongoReturnFileRows, write bool) (int64, error) {
	var knowledgeReceipts int64
	seen := make(map[receiptID]bool, len(receipts))
	for _, receipt := range receipts {
		project := projectID{Tenant: tenant, Project: receipt.Project}
		key := projectCommandReceiptID(project, receipt.CommandKey)
		if seen[key] || !validMongoReturnFileReceipt(key, receipt.Receipt, rows.conflicts) {
			return 0, fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid file or retention receipt.")
		}
		seen[key] = true
		if err := s.checkMongoReturnFileProject(ctx, project, rows); err != nil {
			return 0, err
		}
		if err := s.storeMongoReturnResultReceipt(ctx, key, receipt.Receipt, write); err != nil {
			return 0, err
		}
		if key.Kind == storage.KnowledgeRetentionKind {
			knowledgeReceipts++
		}
	}
	filter := bson.D{{Key: "_id.kind", Value: bson.D{{Key: "$in", Value: bson.A{memoryFileSyncKind, memoryFileResolveKind, storage.MemoryFilePinKind, storage.MemoryFileRetentionKind, storage.KnowledgeRetentionKind}}}}}
	return knowledgeReceipts, s.checkMongoReturnRowCount(ctx, receiptCollection, filter, int64(len(receipts)))
}

// fileReceiptKey recovers the portable request scope from a MongoDB receipt ID.
func fileReceiptKey(id receiptID) storage.CommandKey {
	return storage.CommandKey{Project: id.Scope.Project, Principal: id.Principal, Kind: id.Kind, RequestID: id.Request}
}

func validMongoReturnFileReceipt(key receiptID, receipt storage.Receipt, conflicts map[memoryFileConflictID]memoryFileConflict) bool {
	if !identifier.MatchString(key.Request) || !storage.ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" {
		return false
	}
	switch key.Kind {
	case memoryFileSyncKind, memoryFileResolveKind:
		return key.Principal == archiveOwner && validFileReceipt(key, receipt.Body, conflicts)
	case storage.MemoryFilePinKind:
		return storage.ValidateMemoryFilePinReceipt(fileReceiptKey(key), receipt) == nil
	case storage.MemoryFileRetentionKind:
		return storage.ValidateMemoryFileRetentionReceipt(fileReceiptKey(key), receipt) == nil
	case storage.KnowledgeRetentionKind:
		expected := projectCommandReceiptID(key.Scope, storage.KnowledgeRetentionReceiptKey(key.Scope.Project, key.Request))
		var counts map[string]*int
		return key == expected && json.Unmarshal(receipt.Body, &counts) == nil && len(counts) == 2 &&
			validRetentionCount(counts["FileVersions"]) && validRetentionCount(counts["GraphObjects"])
	default:
		return false
	}
}

func mongoReturnFilesReceipt(previous map[string]int64, rows mongoReturnFileRows, pins, receipts, knowledgeReceipts int64) (mongoReturnDataReceipt, error) {
	conflicts := int64(len(rows.conflicts))
	if previous[memoryFileConflictCollection] != conflicts || previous[memoryFilePinCollection] != pins || previous["command_receipts"] < receipts {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return file counts do not match the verified source.")
	}
	deferred := maps.Clone(previous)
	delete(deferred, memoryFileConflictCollection)
	delete(deferred, memoryFilePinCollection)
	if remaining := deferred["command_receipts"] - receipts; remaining > 0 {
		deferred["command_receipts"] = remaining
	} else {
		delete(deferred, "command_receipts")
	}
	return mongoReturnDataReceipt{Copied: map[string]int64{memoryFileConflictCollection: conflicts, memoryFilePinCollection: pins,
		"memory_file_receipts": receipts - knowledgeReceipts, "knowledge_retention_receipts": knowledgeReceipts, "legacy_file_pins": rows.legacy},
		Deferred: deferred}, nil
}
