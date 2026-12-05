// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"maps"
	"slices"

	"mantis.local/mantis/hub/storage"
)

func (rows *mongoArchiveRows) projectControlReceiptRows(ctx context.Context, records map[receiptID]taskResultReceipt) ([]storage.RuntimeArchiveReceipt, error) {
	keys := slices.SortedFunc(maps.Keys(records), compareArchiveReceiptIDs)
	out := make([]storage.RuntimeArchiveReceipt, 0, len(keys))
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row := records[key]
		_, agentKnown := rows.agents[agentID{Tenant: rows.tenant, Actor: key.Principal}]
		delegatedOverride := key.Kind == storage.RuleOverrideWriteKind && agentKnown
		if _, found := rows.projects[key.Scope]; !found || row.Count != 1 || (key.Principal != "@owner" && !delegatedOverride) {
			return nil, errors.New("MongoDB archive control receipt has invalid coordinates")
		}
		out = append(out, storage.RuntimeArchiveReceipt{CommandKey: storage.CommandKey{Project: key.Scope.Project,
			Principal: key.Principal, Kind: key.Kind, RequestID: key.Request},
			Receipt: storage.Receipt{Fingerprint: row.Fingerprint, CredentialFingerprint: row.CredentialFingerprint, Body: row.Body}})
	}
	return out, nil
}
