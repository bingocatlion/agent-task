// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func (s *Store) stageMongoReturnMemoryReceipts(ctx context.Context, tenant string, receipts []storage.RuntimeArchiveReceipt,
	rows *mongoReturnMemoryRows, write bool) error {
	seen := make(map[receiptID]bool, len(receipts))
	for _, receipt := range receipts {
		project := projectID{Tenant: tenant, Project: receipt.Project}
		key := projectCommandReceiptID(project, receipt.CommandKey)
		if seen[key] || !matchesMongoReturnMemoryReceipt(key, receipt.Receipt, rows) {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return memory receipt does not match its revision or retirement boundary.")
		}
		seen[key] = true
		if !(key.Kind == storage.MemoryWriteKind && key.Principal == "@owner") {
			if err := s.checkMongoReturnMemoryAgent(ctx, tenant, key.Principal, rows); err != nil {
				return err
			}
		}
		if err := s.storeMongoReturnResultReceipt(ctx, key, receipt.Receipt, write); err != nil {
			return err
		}
	}
	filter := bson.D{{Key: "_id.kind", Value: bson.D{{Key: "$in", Value: bson.A{storage.MemoryWriteKind, memoryDeleteKind}}}}}
	return s.checkMongoReturnRowCount(ctx, receiptCollection, filter, int64(len(receipts)))
}

func matchesMongoReturnMemoryReceipt(key receiptID, receipt storage.Receipt, rows *mongoReturnMemoryRows) bool {
	if !rows.projects[key.Scope] || !identifier.MatchString(key.Request) || !storage.ValidSHA256(receipt.Fingerprint) ||
		receipt.CredentialFingerprint != "" {
		return false
	}
	switch key.Kind {
	case storage.MemoryWriteKind:
		var meta struct {
			Version int       `json:"version"`
			Author  string    `json:"author"`
			Created time.Time `json:"created_at"`
		}
		return (identifier.MatchString(key.Principal) || key.Principal == "@owner") &&
			json.Unmarshal(receipt.Body, &meta) == nil && !meta.Created.IsZero() &&
			hasMemoryReceiptTime(rows.stamps, mongoReturnMemoryStamp{key.Scope, meta.Version, meta.Author, meta.Created.UTC()})
	case memoryDeleteKind:
		var deletion storage.MemoryDeletion
		if !identifier.MatchString(key.Principal) || json.Unmarshal(receipt.Body, &deletion) != nil ||
			deletion.Project != key.Scope.Project || deletion.Version != 0 || deletion.ThroughVersion < 1 || deletion.DeletedAt.IsZero() {
			return false
		}
		tombstone, found := rows.tombstones[memoryKey(key.Scope, deletion.MemoryRef)]
		return found && (deletion.ThroughVersion < tombstone.ThroughVersion ||
			deletion.ThroughVersion == tombstone.ThroughVersion && key.Principal == tombstone.DeletedBy &&
				knowledgeReceiptTimeMatches(tombstone.DeletedAt, deletion.DeletedAt))
	default:
		return false
	}
}

// A previously imported revision can lack the precision of its original receipt.
func hasMemoryReceiptTime(stamps map[mongoReturnMemoryStamp]bool, stamp mongoReturnMemoryStamp) bool {
	if stamps[stamp] {
		return true
	}
	stamp.Created = stamp.Created.Truncate(time.Millisecond)
	return stamps[stamp]
}

func knowledgeReceiptTimeMatches(stored, received time.Time) bool {
	return stored.Equal(receiptTimeAtStoredPrecision(stored, received))
}
