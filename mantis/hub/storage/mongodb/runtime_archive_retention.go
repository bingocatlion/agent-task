// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"mantis.local/mantis/hub/storage"
)

func (archive RuntimeArchive) KnowledgeRetentionReceiptCount() int {
	return len(archive.retentionReceipts)
}

func (rows *mongoArchiveRows) projectRetentionReceipts(ctx context.Context) ([]storage.RuntimeArchiveReceipt, error) {
	var out []storage.RuntimeArchiveReceipt
	for _, id := range slices.SortedFunc(maps.Keys(rows.retentionReceipts), compareArchiveReceiptIDs) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		prior := rows.retentionReceipts[id]
		key := storage.KnowledgeRetentionReceiptKey(id.Scope.Project, id.Request)
		_, project := rows.projects[id.Scope]
		var counts map[string]*int
		if !project || id != projectCommandReceiptID(id.Scope, key) || !identifier.MatchString(id.Request) ||
			!archiveDigest(prior.Fingerprint) || prior.Count != 1 || prior.CredentialFingerprint != "" ||
			json.Unmarshal(prior.Body, &counts) != nil || len(counts) != 2 ||
			!validRetentionCount(counts["FileVersions"]) || !validRetentionCount(counts["GraphObjects"]) {
			return nil, errors.New("MongoDB archive knowledge retention receipt has invalid coordinates or result")
		}
		out = append(out, storage.RuntimeArchiveReceipt{CommandKey: key,
			Receipt: storage.Receipt{Fingerprint: prior.Fingerprint, Body: prior.Body}})
	}
	return out, nil
}

func validRetentionCount(count *int) bool {
	return count != nil && *count >= 0 && *count <= maxFileRetentionBatch
}
