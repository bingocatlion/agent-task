// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"errors"
	"math"
	"time"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimePrimaryCredentials = (*TenantStore)(nil)

type primaryCredential struct {
	agent   runtimeAgent
	project runtimeProject
	grant   runtimeGrant
	key     string
	token   runtimeCredential
	at      time.Time
}

func (current primaryCredential) active() bool {
	return !current.agent.Disabled && current.grant.Enabled && current.token.GrantEpoch == current.grant.CredentialEpoch &&
		current.token.activeAt(current.at)
}

func (current primaryCredential) metadata(token runtimeCredential) storage.RuntimeCredentialMetadata {
	return storage.RuntimeCredentialMetadata{
		Actor: storage.RuntimeActor{ID: token.Agent, Project: current.project.ID, Name: current.agent.Name,
			Scope: current.grant.Scope, Reviewer: current.grant.Reviewer},
		TokenID: token.ID, Generation: token.Generation, Expires: token.Expires,
	}
}

func validPrimaryCredential(in storage.RuntimeCredentialChange) bool {
	return validCredentialIdentity(in) && (in.Project == "" || storage.ValidRuntimeIdentifier(in.Project)) &&
		(in.RequestID == "" || storage.ValidRuntimeIdentifier(in.RequestID)) && in.PermissionPolicy == "" &&
		in.Lifetime >= time.Second && in.Lifetime <= storage.AgentCredentialMaxLifetime && in.Lifetime%time.Second == 0
}

func readPrimaryCredential(ctx context.Context, view Snapshot, in storage.RuntimeCredentialChange) (primaryCredential, error) {
	var out primaryCredential
	agent, err := credentialIdentity(ctx, view, in)
	if err != nil {
		return out, err
	}
	if in.Project != "" && in.Project != agent.Home {
		return out, runtimeFault("VALIDATION", "A primary credential belongs to its home project.")
	}
	return findPrimaryCredential(ctx, view, in.AgentID, agent)
}

func findPrimaryCredential(ctx context.Context, view Snapshot, agentID string, agent runtimeAgent) (primaryCredential, error) {
	var out primaryCredential
	project, err := projectRecord(ctx, view, agent.Home)
	if err != nil {
		return out, err
	}
	grant, found, err := record[runtimeGrant](ctx, view, grantKey(agent.Home, agentID))
	if err != nil {
		return out, err
	}
	if !found || !grant.Enabled || !grant.Primary || grant.Project != project.ID || !validScope(grant.Scope) {
		return out, runtimeFault("CONFLICT", "This Agent has no enabled home project grant.")
	}
	for generation := agent.Generation; generation > 0; generation-- {
		key, token, err := credentialGeneration(ctx, view, agentID, generation)
		if err != nil {
			return out, err
		}
		if key != "" && token.isPrimary() {
			if token.Project != project.ID || token.Channel != storage.CredentialChannelBoth || token.Policy != "" {
				return out, ErrNodeIntegrity
			}
			return primaryCredential{agent: agent, project: project, grant: grant, key: key, token: token, at: view.observedTime()}, nil
		}
	}
	return out, ErrNodeIntegrity
}

// RotateRuntimeAgent replaces the primary token and can retain its immediate predecessor for a bounded overlap.
func (s *TenantStore) RotateRuntimeAgent(ctx context.Context, in storage.RuntimeCredentialChange) (storage.RuntimeCredentialRotation, error) {
	var zero storage.RuntimeCredentialRotation
	if !validPrimaryCredential(in) || len(in.NewCredential) < 16 || in.Grace < 0 || in.Grace > storage.AgentCredentialMaxGrace ||
		in.Grace > in.Lifetime || in.Grace%time.Second != 0 {
		return zero, runtimeFault("VALIDATION", "Supply a valid primary credential, lifetime and grace period.")
	}
	id := "token_" + rand.Text()
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuntimeCredentialRotation, error) {
		current, err := readPrimaryCredential(ctx, tx.snapshot, in)
		if err != nil {
			return zero, err
		}
		activeID := ""
		if current.active() {
			activeID = current.token.ID
		}
		return in.RecordRotation(ctx, current.project.ID, receipts, storage.CredentialRotationKey(in.OwnerCredential), activeID,
			func() (storage.RuntimeCredentialRotation, error) {
				return tx.rotatePrimaryCredential(ctx, in, current, id)
			})
	}
	return runRuntimeKeyedCommand(ctx, s, in.Tenant, in.RequestID, credentialReceiptKey, plan)
}

func (tx *runtimeMutation) rotatePrimaryCredential(ctx context.Context, in storage.RuntimeCredentialChange, current primaryCredential, id string) (storage.RuntimeCredentialRotation, error) {
	var zero storage.RuntimeCredentialRotation
	key := credentialKey(in.NewCredential)
	if _, exists, err := tx.snapshot.Get(ctx, key); err != nil {
		return zero, err
	} else if exists {
		return zero, runtimeFault("CONFLICT", "Credential already exists.")
	}
	if current.agent.Generation == math.MaxInt64 {
		return zero, errors.New("ScyllaDB credential generation is exhausted")
	}
	var previousExpiry *time.Time
	if in.Grace > 0 && current.active() {
		expires := current.at.Add(in.Grace)
		if current.token.Expires.Before(expires) {
			expires = current.token.Expires
		}
		previousExpiry = &expires
	}
	if err := tx.retirePrimaryCredentials(ctx, in.AgentID, current, previousExpiry); err != nil {
		return zero, err
	}
	agent := current.agent
	agent.Generation++
	agent.Disabled = false
	token := runtimeCredential{ID: id, Agent: in.AgentID, Project: current.project.ID, Channel: storage.CredentialChannelBoth,
		Generation: agent.Generation, GrantEpoch: current.grant.CredentialEpoch, Expires: current.at.Add(in.Lifetime), Primary: true}
	if err := tx.put("agent/"+in.AgentID, agent); err != nil {
		return zero, err
	}
	if err := tx.put(credentialGenerationKey(in.AgentID, token.Generation), key); err != nil {
		return zero, err
	}
	if err := tx.put(key, token); err != nil {
		return zero, err
	}
	if err := tx.transferRuntimeRuleGrants(ctx, current.token, token); err != nil {
		return zero, err
	}
	out := storage.RuntimeCredentialRotation{RuntimeCredentialMetadata: current.metadata(token), Token: in.NewCredential}
	out.PreviousExpiresAt = previousExpiry
	return out, tx.publishPrimaryEvent(current, "agent_credential_rotated")
}

func (tx *runtimeMutation) retirePrimaryCredentials(ctx context.Context, id string, current primaryCredential, previousExpiry *time.Time) error {
	for generation := current.agent.Generation; generation > 0; generation-- {
		key, token, err := credentialGeneration(ctx, tx.snapshot, id, generation)
		if err != nil {
			return err
		}
		// A previously disabled Agent must not regain any earlier bearer on reactivation.
		if key == "" || (!current.agent.Disabled && !token.isPrimary()) {
			continue
		}
		if key == current.key && previousExpiry != nil {
			token.Expires = *previousExpiry
			if err := tx.put(key, token); err != nil {
				return err
			}
		} else if err := tx.stageCredentialRevocation(key, token, current.at); err != nil {
			return err
		}
	}
	return nil
}

// RenewRuntimeAgent extends the newest active primary without returning its bearer.
func (s *TenantStore) RenewRuntimeAgent(ctx context.Context, in storage.RuntimeCredentialChange) (storage.RuntimeCredentialMetadata, error) {
	var zero storage.RuntimeCredentialMetadata
	if !validPrimaryCredential(in) {
		return zero, runtimeFault("VALIDATION", "Supply a valid Agent, request ID and renewal lifetime.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuntimeCredentialMetadata, error) {
		current, err := readPrimaryCredential(ctx, tx.snapshot, in)
		if err != nil {
			return zero, err
		}
		return in.RecordRenewal(ctx, current.project.ID, receipts, func() (storage.RuntimeCredentialMetadata, error) {
			if !current.active() {
				return zero, runtimeFault("CONFLICT", "Renewal requires an active current credential.")
			}
			token := current.token
			token.Expires = current.at.Add(in.Lifetime)
			if !token.Expires.After(current.token.Expires) {
				return zero, runtimeFault("VALIDATION", "Renewal must extend the current credential expiry.")
			}
			tx.deadline = current.token.Expires
			if err := tx.put(current.key, token); err != nil {
				return zero, err
			}
			return current.metadata(token), tx.publishPrimaryEvent(current, "agent_credential_renewed")
		})
	}
	return runRuntimeKeyedCommand(ctx, s, in.Tenant, in.RequestID, credentialReceiptKey, plan)
}

func (tx *runtimeMutation) publishPrimaryEvent(current primaryCredential, kind string) error {
	project := current.project
	if err := tx.event(&project, storage.RuntimeProjectEvent{Kind: kind, Status: "active", Actor: runtimeOwner, At: current.at}); err != nil {
		return err
	}
	return tx.put("project/"+project.ID, project)
}
