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

func (rows *mongoArchiveRows) projectCredentialReceipts(ctx context.Context) ([]storage.RuntimeArchiveReceipt, error) {
	keys := slices.SortedFunc(maps.Keys(rows.credentialReceipts), compareArchiveReceiptIDs)
	out := make([]storage.RuntimeArchiveReceipt, 0, len(keys))
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		prior := rows.credentialReceipts[key]
		_, projectKnown := rows.projects[key.Scope]
		if !projectKnown || key.Principal != "@owner" || !identifier.MatchString(key.Request) ||
			!storage.ValidSHA256(prior.Fingerprint) || prior.CredentialFingerprint != "" || prior.Count != 1 {
			return nil, errors.New("MongoDB archive credential receipt has invalid coordinates or body")
		}
		receipt := storage.Receipt{Fingerprint: prior.Fingerprint, Body: prior.Body}
		if key.Kind == storage.CredentialRevocationKind {
			if err := storage.ValidateCredentialRevocationReceipt(receipt); err != nil {
				return nil, err
			}
		} else if len(prior.Body) < 32 {
			return nil, errors.New("MongoDB archive credential receipt has invalid body")
		}
		if key.Kind == storage.CredentialRenewalKind {
			var metadata storage.RuntimeCredentialMetadata
			if err := json.Unmarshal(prior.Body, &metadata); err != nil || !rows.validRenewalReceipt(key, metadata) {
				return nil, errors.New("MongoDB archive credential renewal receipt has invalid metadata")
			}
		}
		out = append(out, storage.RuntimeArchiveReceipt{CommandKey: storage.CommandKey{Project: key.Scope.Project,
			Principal: key.Principal, Kind: key.Kind, RequestID: key.Request},
			Receipt: receipt})
	}
	return out, nil
}

func (rows *mongoArchiveRows) validRenewalReceipt(key receiptID, metadata storage.RuntimeCredentialMetadata) bool {
	agent, known := rows.agents[agentID{Tenant: rows.tenant, Actor: metadata.Actor.ID}]
	return known && !agent.Owner && !metadata.Actor.Owner && agent.Identity.Home == key.Scope.Project &&
		metadata.Actor.Project == key.Scope.Project && identifier.MatchString(metadata.TokenID) &&
		metadata.Generation > 0 && metadata.Generation <= agent.Identity.Generation && !metadata.Expires.IsZero()
}
