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
		switch {
		case key.Kind == storage.MemorySearchRebuildKind:
			if err := s.checkMongoReturnMemoryReference(ctx, projectCollection, project); err != nil {
				return err
			}
		case key.Principal != "@owner":
			if err := s.checkMongoReturnMemoryAgent(ctx, tenant, key.Principal, rows); err != nil {
				return err
			}
		}
		if err := s.storeMongoReturnResultReceipt(ctx, key, receipt.Receipt, write); err != nil {
			return err
		}
	}
	filter := bson.D{{Key: "_id.kind", Value: bson.D{{Key: "$in", Value: bson.A{storage.MemoryWriteKind, memoryDeleteKind, storage.MemorySearchRebuildKind}}}}}
	return s.checkMongoReturnRowCount(ctx, receiptCollection, filter, int64(len(receipts)))
}

func matchesMongoReturnMemoryReceipt(key receiptID, receipt storage.Receipt, rows *mongoReturnMemoryRows) bool {
	if key.Kind == storage.MemorySearchRebuildKind {
		return storage.ValidateMemorySearchRebuildReceipt(fileReceiptKey(key), receipt) == nil
	}
	if !rows.projects[key.Scope] || !identifier.MatchString(key.Request) || !storage.ValidSHA256(receipt.Fingerprint) ||
		receipt.CredentialFingerprint != "" {
		return false
	}
	switch key.Kind {
	case storage.MemoryWriteKind:
		return rows.writeEvidence.matches(key, receipt.Body)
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

type memoryWriteArchiveEvidence struct {
	stamps    map[mongoReturnMemoryStamp]bool
	files     map[memoryRevisionID]mongoReturnMemoryStamp
	fileHeads map[memoryID]int
}

func newMemoryWriteArchiveEvidence() memoryWriteArchiveEvidence {
	return memoryWriteArchiveEvidence{stamps: make(map[mongoReturnMemoryStamp]bool),
		files: make(map[memoryRevisionID]mongoReturnMemoryStamp), fileHeads: make(map[memoryID]int)}
}

func (e memoryWriteArchiveEvidence) add(id memoryRevisionID, author string, created time.Time) {
	stamp := mongoReturnMemoryStamp{id.Memory.Project, id.Version, author, created.UTC()}
	e.stamps[stamp] = true
	if id.Memory.Scope == "file" {
		e.files[id] = stamp
		e.fileHeads[id.Memory] = max(e.fileHeads[id.Memory], id.Version)
	}
}

func (e memoryWriteArchiveEvidence) matches(key receiptID, body []byte) bool {
	meta, err := storage.DecodeMemoryWriteReceipt(body)
	if err != nil || (key.Principal != "@owner" && !identifier.MatchString(key.Principal)) {
		return false
	}
	if meta.FileKey == "" {
		return hasMemoryReceiptTime(e.stamps, mongoReturnMemoryStamp{key.Scope, meta.Version, meta.Author, meta.Created.UTC()})
	}
	if key.Principal != "@owner" {
		return false
	}
	file := memoryKey(key.Scope, storage.MemoryRef{Project: key.Scope.Project, Scope: "file", Key: meta.FileKey})
	if stamp, found := e.files[memoryRevisionID{Memory: file, Version: meta.Version}]; found {
		return stamp.Author == meta.Author && knowledgeReceiptTimeMatches(stamp.Created, meta.Created)
	}
	// Retention can remove older versions while leaving their keyed writes reserved.
	return e.fileHeads[file] > meta.Version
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
