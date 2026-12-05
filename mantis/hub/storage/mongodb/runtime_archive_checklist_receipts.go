// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"maps"
	"slices"

	"mantis.local/mantis/hub/storage"
)

func (rows *mongoArchiveRows) projectChecklistReceipts(ctx context.Context) ([]storage.RuntimeArchiveReceipt, error) {
	keys := slices.SortedFunc(maps.Keys(rows.checklistReceipts), compareArchiveReceiptIDs)
	out := make([]storage.RuntimeArchiveReceipt, 0, len(keys))
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row := rows.checklistReceipts[key]
		if _, found := rows.projects[key.Scope]; !found || row.Count != 1 {
			return nil, errors.New("MongoDB archive checklist receipt has invalid coordinates")
		}
		out = append(out, storage.RuntimeArchiveReceipt{CommandKey: storage.CommandKey{Project: key.Scope.Project,
			Principal: key.Principal, Kind: key.Kind, RequestID: key.Request},
			Receipt: storage.Receipt{Fingerprint: row.Fingerprint, CredentialFingerprint: row.CredentialFingerprint, Body: row.Body}})
	}
	return out, storage.ValidateChecklistImportReceiptSet(out)
}
