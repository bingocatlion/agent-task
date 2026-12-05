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
		coordinates := storage.CommandKey{Project: key.Scope.Project, Principal: key.Principal, Kind: key.Kind, RequestID: key.Request}
		switch key.Kind {
		case storage.CredentialRevocationKind:
			if err := storage.ValidateCredentialRevocationReceipt(receipt); err != nil {
				return nil, err
			}
		case storage.AgentDeactivationKind:
			saved, err := storage.DecodeAgentDeactivationReceipt(coordinates, receipt)
			if err != nil {
				return nil, err
			}
			agent, known := rows.agents[agentID{Tenant: rows.tenant, Actor: saved.AgentID}]
			if !known || agent.Owner || agent.Identity.Home != coordinates.Project {
				return nil, errors.New("MongoDB archive Agent deactivation receipt has no matching home project")
			}
		default:
			if len(prior.Body) < 32 {
				return nil, errors.New("MongoDB archive credential receipt has invalid body")
			}
		}
		if key.Kind == storage.CredentialRenewalKind {
			var metadata storage.RuntimeCredentialMetadata
			if err := json.Unmarshal(prior.Body, &metadata); err != nil || !rows.validRenewalReceipt(key, metadata) {
				return nil, errors.New("MongoDB archive credential renewal receipt has invalid metadata")
			}
		}
		if key.Kind == storage.ProjectGrantKind {
			saved, err := storage.DecodeProjectGrantReceipt(coordinates, receipt)
			if err != nil {
				return nil, err
			}
			agent, agentKnown := rows.agents[agentID{Tenant: rows.tenant, Actor: saved.AgentID}]
			grant, grantKnown := rows.grants[grantID{Tenant: rows.tenant, Project: key.Scope.Project, Actor: saved.AgentID}]
			if !agentKnown || agent.Owner || !grantKnown || !saved.MatchesGrant(grantMetadata(grant, agent.Identity.Home)) {
				return nil, errors.New("MongoDB archive project grant receipt has no matching revision")
			}
		}
		out = append(out, storage.RuntimeArchiveReceipt{CommandKey: coordinates, Receipt: receipt})
	}
	return out, nil
}

func (rows *mongoArchiveRows) validRenewalReceipt(key receiptID, metadata storage.RuntimeCredentialMetadata) bool {
	agent, known := rows.agents[agentID{Tenant: rows.tenant, Actor: metadata.Actor.ID}]
	return known && !agent.Owner && !metadata.Actor.Owner && agent.Identity.Home == key.Scope.Project &&
		metadata.Actor.Project == key.Scope.Project && identifier.MatchString(metadata.TokenID) &&
		metadata.Generation > 0 && metadata.Generation <= agent.Identity.Generation && !metadata.Expires.IsZero()
}
