// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

type archiveMongoRuleSyncEvent struct {
	project, principal, target string
	at                         time.Time
}

// projectRuleSync binds current workspace state to its complete original confirmation history.
func (rows *mongoArchiveRows) projectRuleSync(ctx context.Context, image *RuntimeArchive, eventPrecision time.Duration) error {
	events := make(map[archiveMongoRuleSyncEvent]int)
	for _, project := range image.Projects {
		for _, event := range project.Events {
			if event.Kind == "rule.synced" {
				events[archiveMongoRuleSyncEvent{project.Project.ID, event.Actor, event.Status, event.At.UTC().Truncate(eventPrecision)}]++
			}
		}
	}
	history := make(map[ruleSyncID][]storage.RuleSyncReceipt)
	for _, key := range slices.SortedFunc(maps.Keys(rows.ruleSyncReceipts), compareArchiveReceiptIDs) {
		if err := ctx.Err(); err != nil {
			return err
		}
		prior := rows.ruleSyncReceipts[key]
		row, err := rows.decodeArchivedRuleSync(key, prior)
		if err != nil {
			return err
		}
		id := makeRuleSyncID(key.Scope, key.Principal, row.RuleSyncScope)
		event := archiveMongoRuleSyncEvent{row.Project, row.Principal, row.Target, row.SyncedAt.Truncate(eventPrecision)}
		if events[event] < 1 {
			return errors.New("MongoDB archive workspace confirmation has no original event")
		}
		events[event]--
		history[id] = append(history[id], row)
		image.RuleSyncReceipts = append(image.RuleSyncReceipts, storage.RuntimeArchiveReceipt{
			CommandKey: storage.CommandKey{Project: key.Scope.Project, Principal: key.Principal, Kind: key.Kind, RequestID: key.Request},
			Receipt:    storage.Receipt{Fingerprint: prior.Fingerprint, Body: prior.Body},
		})
	}
	for _, count := range events {
		if count != 0 {
			return errors.New("MongoDB archive workspace events are missing confirmation receipts")
		}
	}
	if len(history) != len(rows.ruleSyncStates) {
		return errors.New("MongoDB archive workspace states do not match confirmation history")
	}
	for id, state := range rows.ruleSyncStates {
		if err := ctx.Err(); err != nil {
			return err
		}
		state.Value.SyncedAt = ruleTime(state.Value.SyncedAt, state.SyncedSubmillis)
		series := history[id]
		if !state.valid() || len(series) == 0 || int64(len(series)) != state.Value.Revision {
			return errors.New("MongoDB archive workspace state has incomplete confirmation history")
		}
		slices.SortFunc(series, func(a, b storage.RuleSyncReceipt) int { return cmp.Compare(a.Revision, b.Revision) })
		for i, receipt := range series {
			if receipt.Revision != int64(i)+1 {
				return errors.New("MongoDB archive workspace confirmation history is not contiguous")
			}
		}
		if state.Value != series[len(series)-1] {
			return errors.New("MongoDB archive workspace state differs from its latest confirmation")
		}
		image.RuleSyncStates = append(image.RuleSyncStates, state.Value)
	}
	return nil
}

// decodeArchivedRuleSync authenticates the response coordinates and the original request fingerprint.
func (rows *mongoArchiveRows) decodeArchivedRuleSync(key receiptID, prior taskResultReceipt) (storage.RuleSyncReceipt, error) {
	var receipt storage.RuleSyncReceipt
	if prior.Count != 1 || prior.CredentialFingerprint != "" || json.Unmarshal(prior.Body, &receipt) != nil {
		return receipt, errors.New("MongoDB archive workspace confirmation has an invalid response")
	}
	receipt.SyncedAt = receipt.SyncedAt.UTC()
	row := ruleSyncDocument{ID: makeRuleSyncID(key.Scope, key.Principal, receipt.RuleSyncScope), Value: receipt}
	_, principal := rows.agents[agentID{Tenant: rows.tenant, Actor: key.Principal}]
	if !principal || !row.valid() || receipt.RequestID != key.Request || !rows.hasArchiveRuleScope(key.Scope, receipt.RepositoryID) {
		return receipt, errors.New("MongoDB archive workspace confirmation has invalid coordinates")
	}
	expected := receipt.Revision - 1
	body, err := json.Marshal(storage.RuleSyncReport{RuleSyncScope: receipt.RuleSyncScope, ExpectedRevision: &expected,
		RequestID: receipt.RequestID, ManifestDigest: receipt.ManifestDigest})
	if err != nil || digestCredential(string(body)) != prior.Fingerprint {
		return receipt, errors.New("MongoDB archive workspace confirmation does not match its original request")
	}
	return receipt, nil
}
