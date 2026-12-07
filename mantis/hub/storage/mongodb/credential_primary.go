// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

type primaryCredential struct {
	agent   managedAgent
	grant   managedGrant
	project projectState
	token   credentialDocument
}

func (p primaryCredential) active() bool {
	return p.agent.Active && p.token.Active && p.token.Expires.After(p.project.LeaseClock) &&
		currentGrantEpoch(p.token.Authority.GrantEpoch, p.grant.CredentialEpoch)
}

func (s *Store) fencePrimaryCredential(ctx context.Context, in storage.RuntimeCredentialChange) (primaryCredential, error) {
	var target primaryCredential
	agent, err := s.fenceManagedAgent(ctx, in)
	if err != nil {
		return target, err
	}
	if in.Project != "" && in.Project != agent.Home {
		return target, fault("VALIDATION", "The primary credential belongs to the Agent's home project.")
	}
	grant, err := s.fenceCredentialGrant(ctx, agent.ID, agent.Home)
	if err != nil {
		return target, err
	}
	project, err := s.fenceLeaseProject(ctx, storage.ProjectKey{Tenant: in.Tenant, Project: agent.Home})
	if err != nil {
		return target, err
	}
	token, err := s.latestPrimaryCredential(ctx, agent.ID, agent.Home)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = nil
	}
	return primaryCredential{agent: agent, grant: grant, project: project, token: token}, err
}

// latestPrimaryCredential includes inactive generations so replay cannot select a retained predecessor.
func (s *Store) latestPrimaryCredential(ctx context.Context, agent agentID, project string) (credentialDocument, error) {
	filter := append(agentCredentialFilter(agent), bson.E{Key: "project", Value: project},
		bson.E{Key: "independent", Value: bson.D{{Key: "$ne", Value: true}}})
	query := options.FindOne().SetSort(bson.D{{Key: "generation", Value: -1}})
	var token credentialDocument
	err := s.db.Collection(credentialCollection).FindOne(ctx, filter, query).Decode(&token)
	if err == nil {
		err = normalizeAgentCredential(agent, &token)
	}
	if err == nil && (token.Independent || token.Authority.Project != project) {
		err = errors.New("MongoDB primary credential belongs outside the Agent's home project")
	}
	return token, err
}

// RotateRuntimeAgent replaces the primary credential and optionally retains one predecessor.
func (s *Store) RotateRuntimeAgent(ctx context.Context, in storage.RuntimeCredentialChange) (storage.RuntimeCredentialRotation, error) {
	var zero storage.RuntimeCredentialRotation
	// Primary credentials remain bound to the original project and both transports.
	in.Channel = storage.CredentialChannelBoth
	if in.PermissionPolicy != "" || in.Grace < 0 || in.Grace > storage.AgentCredentialMaxGrace ||
		(in.Grace != 0 && in.Grace >= in.Lifetime) {
		return zero, fault("VALIDATION", "Supply a valid primary credential and grace period.")
	}
	if err := validateCredentialIssuance(in); err != nil {
		return zero, err
	}
	return runCredentialMutationWithContendedReceipt(ctx, s, tenantWriteScope(in.Tenant), in.RequestID, "", func(ctx context.Context) (storage.RuntimeCredentialRotation, error) {
		target, err := s.fencePrimaryCredential(ctx, in)
		if err != nil {
			return zero, err
		}
		current := ""
		if target.active() {
			current = target.token.TokenID
		}
		receipts := credentialReceipts{store: s, tenant: in.Tenant}
		return in.RecordRotation(ctx, target.agent.Home, receipts, storage.CredentialRotationKey(in.OwnerCredential), current,
			func() (storage.RuntimeCredentialRotation, error) { return s.rotatePrimaryCredential(ctx, in, target) })
	})
}

func (s *Store) rotatePrimaryCredential(ctx context.Context, in storage.RuntimeCredentialChange, target primaryCredential) (storage.RuntimeCredentialRotation, error) {
	var zero storage.RuntimeCredentialRotation
	agent, project := target.agent, target.project
	filter := append(agentCredentialFilter(agent.ID), bson.E{Key: "active", Value: true})
	if agent.Active {
		filter = append(filter, bson.E{Key: "independent", Value: bson.D{{Key: "$ne", Value: true}}})
	}
	var graceUntil *time.Time
	if in.Grace > 0 && target.active() {
		until := project.LeaseClock.Add(in.Grace).UTC().Truncate(time.Millisecond)
		if target.token.Expires.Before(until) {
			until = target.token.Expires.UTC()
		}
		graceUntil = &until
		filter = append(filter, bson.E{Key: "_id", Value: bson.D{{Key: "$ne", Value: target.token.ID}}})
	}
	// Reactivation of a legacy disabled Agent also seals credentials left by earlier catalogs.
	revoked, err := s.db.Collection(credentialCollection).UpdateMany(ctx, filter, credentialRevocation(project))
	if err != nil {
		return zero, err
	}
	if !agent.Active && revoked.ModifiedCount > 0 {
		if target.grant.CredentialEpoch == math.MaxInt64 {
			return zero, errors.New("MongoDB project grant epoch is exhausted")
		}
		if err := s.advanceAgentGrantEpochs(ctx, agent.ID); err != nil {
			return zero, err
		}
		target.grant.CredentialEpoch = max(target.grant.CredentialEpoch, 1) + 1
	}
	if graceUntil != nil {
		if err := s.setCredentialExpiry(ctx, target.token.ID, *graceUntil); err != nil {
			return zero, err
		}
	}
	generation, err := s.advanceCredentialGeneration(ctx, agent)
	if err != nil {
		return zero, err
	}
	token := newRuntimeCredential(in, project, target.grant, generation)
	if err := s.writeCredential(ctx, token); err != nil {
		return zero, err
	}
	if err := s.transferPrimaryRuleGrants(ctx, target.token, token); err != nil {
		return zero, err
	}
	receipt := storage.RuntimeCredentialRotation{RuntimeCredentialMetadata: storage.RuntimeCredentialMetadata{
		Actor: credentialActor(agent, target.grant), TokenID: token.TokenID, Generation: generation,
		Expires: token.Expires, PreviousExpiresAt: graceUntil,
	}, Token: in.NewCredential}
	return receipt, s.appendLeaseEvent(ctx, &project, "", agent.ID.Actor, "agent_credential_rotated", "active")
}

// RenewRuntimeAgent extends the current primary credential without revealing any bearer.
func (s *Store) RenewRuntimeAgent(ctx context.Context, in storage.RuntimeCredentialChange) (storage.RuntimeCredentialMetadata, error) {
	var zero storage.RuntimeCredentialMetadata
	if !validCredentialTarget(in) || (in.Project != "" && !identifier.MatchString(in.Project)) ||
		(in.RequestID != "" && !identifier.MatchString(in.RequestID)) ||
		in.Lifetime < time.Second || in.Lifetime > storage.AgentCredentialMaxLifetime || in.Lifetime%time.Second != 0 {
		return zero, fault("VALIDATION", "Supply a valid Agent, request ID and renewal lifetime in seconds.")
	}
	return runCredentialMutationWithContendedReceipt(ctx, s, tenantWriteScope(in.Tenant), in.RequestID, "", func(ctx context.Context) (storage.RuntimeCredentialMetadata, error) {
		target, err := s.fencePrimaryCredential(ctx, in)
		if err != nil {
			return zero, err
		}
		return in.RecordRenewal(ctx, target.agent.Home, credentialReceipts{store: s, tenant: in.Tenant}, func() (storage.RuntimeCredentialMetadata, error) {
			if !target.active() {
				return zero, fault("CONFLICT", "Renewal requires an active current credential.")
			}
			expires := target.project.LeaseClock.Add(in.Lifetime).UTC()
			if !expires.After(target.token.Expires) {
				return zero, fault("VALIDATION", "Renewal must extend the current credential expiry.")
			}
			if err := s.setCredentialExpiry(ctx, target.token.ID, expires); err != nil {
				return zero, err
			}
			out := storage.RuntimeCredentialMetadata{Actor: credentialActor(target.agent, target.grant), TokenID: target.token.TokenID,
				Generation: target.token.Generation, Expires: expires}
			return out, s.appendLeaseEvent(ctx, &target.project, "", target.agent.ID.Actor, "agent_credential_renewed", "active")
		})
	})
}

func (s *Store) setCredentialExpiry(ctx context.Context, id credentialID, expires time.Time) error {
	update := authorityTimeUpdate("expires_at", expiryBeforeMillisField, expires, nil)
	result, err := s.db.Collection(credentialCollection).UpdateByID(ctx, id, update)
	if err == nil && result.MatchedCount != 1 {
		err = errors.New("MongoDB credential disappeared during the expiry update")
	}
	return err
}
