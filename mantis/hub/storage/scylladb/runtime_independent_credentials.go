// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeIndependentCredentials = (*TenantStore)(nil)

func validCredentialIdentity(in storage.RuntimeCredentialChange) bool {
	return storage.ValidRuntimeIdentifier(in.Tenant) && storage.ValidRuntimeIdentifier(in.AgentID) && in.AgentID != runtimeOwner
}

func credentialIdentity(ctx context.Context, view Snapshot, in storage.RuntimeCredentialChange) (runtimeAgent, error) {
	if err := requireRuntimeOwner(ctx, view, in.OwnerCredential); err != nil {
		return runtimeAgent{}, err
	}
	agent, found, err := record[runtimeAgent](ctx, view, "agent/"+in.AgentID)
	if err == nil && !found {
		return runtimeAgent{}, runtimeFault("NOT_FOUND", "Agent not found.")
	}
	return agent, err
}

func credentialGeneration(ctx context.Context, view Snapshot, id string, generation int64) (string, runtimeCredential, error) {
	key, found, err := record[string](ctx, view, credentialGenerationKey(id, generation))
	if err != nil || !found {
		return "", runtimeCredential{}, err
	}
	digest, correctPrefix := strings.CutPrefix(key, "credential/")
	if !correctPrefix || !validNodeRef(digest) {
		return "", runtimeCredential{}, ErrNodeIntegrity
	}
	token, found, err := record[runtimeCredential](ctx, view, key)
	if err == nil && (!found || token.Agent != id || token.Generation != generation) {
		return "", runtimeCredential{}, ErrNodeIntegrity
	}
	return key, token, err
}

// ListRuntimeCredentials returns generation-ordered metadata from one authorized root.
func (s *TenantStore) ListRuntimeCredentials(ctx context.Context, in storage.RuntimeCredentialChange, before int64) (_ []storage.AgentCredentialRecord, resultErr error) {
	if !validCredentialIdentity(in) || before < 0 {
		return nil, runtimeFault("VALIDATION", "Supply a valid Agent and credential generation cursor.")
	}
	view, err := s.OpenSnapshot(ctx, in.Tenant)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	view.verifiedNodes = make(map[string]treeNode)
	agent, err := credentialIdentity(ctx, view, in)
	if err != nil {
		return nil, err
	}
	generation := agent.Generation
	if before != 0 {
		generation = min(generation, before-1)
	}
	at := view.observedTime()
	items := make([]storage.AgentCredentialRecord, 0)
	for ; generation > 0 && len(items) <= storage.AgentCredentialPageSize; generation-- {
		key, token, err := credentialGeneration(ctx, view, in.AgentID, generation)
		if err != nil {
			return nil, err
		}
		if key == "" {
			continue
		}
		permissions, err := storage.CredentialPermissions(token.Policy)
		if err != nil {
			return nil, ErrNodeIntegrity
		}
		grant, found, err := record[runtimeGrant](ctx, view, grantKey(token.Project, token.Agent))
		if err != nil {
			return nil, err
		}
		if !found || grant.Project != token.Project || token.GrantEpoch < 1 || token.GrantEpoch > grant.CredentialEpoch {
			return nil, ErrNodeIntegrity
		}
		item := storage.AgentCredentialRecord{TokenID: token.ID, Generation: token.Generation, Label: token.Label,
			Channel: token.Channel, Project: token.Project, Independent: !token.isPrimary(), Permissions: permissions,
			Expires: token.displayExpiry(), Revoked: token.RevokedAt, LastUsed: token.LastUsedAt}
		item.SetState(at)
		if agent.Disabled || !grant.Enabled || token.GrantEpoch != grant.CredentialEpoch {
			item.State = "revoked"
		}
		items = append(items, item)
	}
	return items, nil
}

// RevokeRuntimeCredential publishes the token fence and its audit event together.
func (s *TenantStore) RevokeRuntimeCredential(ctx context.Context, in storage.RuntimeCredentialChange) error {
	if !validCredentialIdentity(in) || !storage.ValidRuntimeIdentifier(in.TokenID) ||
		(in.RequestID != "" && !storage.ValidRuntimeIdentifier(in.RequestID)) {
		return runtimeFault("VALIDATION", "Supply a valid Agent and credential ID.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (struct{}, error) {
		agent, err := credentialIdentity(ctx, tx.snapshot, in)
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, in.RecordRevocation(ctx, agent.Home, receipts, func() error {
			return tx.revokeRuntimeCredential(ctx, in, agent.Generation)
		})
	}
	_, err := runRuntimeKeyedCommand(ctx, s, in.Tenant, in.RequestID, credentialReceiptKey, plan)
	return err
}

func (tx *runtimeMutation) revokeRuntimeCredential(ctx context.Context, in storage.RuntimeCredentialChange, generation int64) error {
	for ; generation > 0; generation-- {
		key, token, err := credentialGeneration(ctx, tx.snapshot, in.AgentID, generation)
		if err != nil {
			return err
		}
		if key != "" && token.ID == in.TokenID {
			return tx.revokeCredential(ctx, key, token)
		}
	}
	return runtimeFault("NOT_FOUND", "Credential not found for this Agent.")
}

func (tx *runtimeMutation) revokeCredential(ctx context.Context, key string, token runtimeCredential) error {
	if token.RevokedAt != nil {
		return nil
	}
	project, err := projectRecord(ctx, tx.snapshot, token.Project)
	if err != nil {
		return err
	}
	at := tx.snapshot.observedTime()
	if err := tx.stageCredentialRevocation(key, token, at); err != nil {
		return err
	}
	if err := tx.event(&project, storage.RuntimeProjectEvent{Kind: "agent_credential_revoked", Status: "disabled", Actor: runtimeOwner, At: at}); err != nil {
		return err
	}
	return tx.put("project/"+project.ID, project)
}

func (tx *runtimeMutation) stageCredentialRevocation(key string, token runtimeCredential, at time.Time) error {
	if token.RevokedAt != nil {
		return nil
	}
	token.RevokedAt = &at
	expiry := token.Expires
	token.OriginalExpiry = &expiry
	// Earlier Hub versions only read Expires for the individual token fence.
	token.Expires = time.Unix(0, 0).UTC()
	return tx.put(key, token)
}
