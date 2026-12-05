// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

// ListRuntimeCredentials returns a generation-ordered page of credential metadata.
func (s *Store) ListRuntimeCredentials(ctx context.Context, in storage.RuntimeCredentialChange, before int64) ([]storage.AgentCredentialRecord, error) {
	if !validCredentialTarget(in) || before < 0 {
		return nil, fault("VALIDATION", "Supply a valid Agent and credential generation cursor.")
	}
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.AgentCredentialRecord, error) {
		agent, err := s.fenceManagedAgent(ctx, in)
		if err != nil {
			return nil, err
		}
		if before == 1 {
			return []storage.AgentCredentialRecord{}, nil
		}
		project, err := s.fenceLeaseProject(ctx, storage.ProjectKey{Tenant: in.Tenant, Project: agent.Home})
		if err != nil {
			return nil, err
		}
		filter := agentCredentialFilter(agent.ID)
		if before > 1 {
			filter = append(filter, bson.E{Key: "$or", Value: bson.A{
				bson.D{{Key: "generation", Value: bson.D{{Key: "$lt", Value: before}}}},
				bson.D{{Key: "generation", Value: bson.D{{Key: "$exists", Value: false}}}},
			}})
		}
		query := options.Find().SetSort(bson.D{{Key: "generation", Value: -1}}).SetLimit(storage.AgentCredentialPageSize + 1)
		rows, err := findRuntimeRows[credentialDocument](ctx, s.db.Collection(credentialCollection), filter, query)
		if err != nil {
			return nil, err
		}
		out := make([]storage.AgentCredentialRecord, 0, len(rows))
		for _, token := range rows {
			if err := normalizeAgentCredential(agent.ID, &token); err != nil {
				return nil, err
			}
			if (before > 0 && token.Generation >= before) || (len(out) > 0 && token.Generation >= out[len(out)-1].Generation) {
				return nil, errors.New("MongoDB credential page is out of generation order")
			}
			permissions, err := storage.CredentialPermissions(token.Authority.Policy)
			if err != nil {
				return nil, err
			}
			item := storage.AgentCredentialRecord{TokenID: token.TokenID, Generation: token.Generation, Label: token.Label,
				Channel: token.Authority.Channel, Project: token.Authority.Project, Permissions: permissions, Independent: token.Independent,
				Expires: token.Expires.UTC(), Revoked: token.Revoked, LastUsed: token.LastUsed}
			item.SetState(project.LeaseClock)
			out = append(out, item)
		}
		return out, nil
	})
}

// RevokeRuntimeCredential closes exactly one credential while preserving other grants.
func (s *Store) RevokeRuntimeCredential(ctx context.Context, in storage.RuntimeCredentialChange) error {
	if !validCredentialTarget(in) || !identifier.MatchString(in.TokenID) || (in.Project != "" && !identifier.MatchString(in.Project)) ||
		(in.RequestID != "" && !identifier.MatchString(in.RequestID)) {
		return fault("VALIDATION", "Supply a valid Agent and credential ID.")
	}
	transactionKey := in.RequestID
	if transactionKey == "" {
		transactionKey = in.TokenID
	}
	_, err := runTenantMutation(ctx, s, tenantWriteScope(in.Tenant), transactionKey, func(ctx context.Context) (struct{}, error) {
		agent, err := s.fenceManagedAgent(ctx, in)
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, in.RecordRevocation(ctx, agent.Home, credentialReceipts{store: s, tenant: in.Tenant}, func() error {
			return s.revokeRuntimeCredential(ctx, in, agent.ID)
		})
	})
	return err
}

func (s *Store) revokeRuntimeCredential(ctx context.Context, in storage.RuntimeCredentialChange, agent agentID) error {
	token, err := s.readAgentCredential(ctx, agent, in.TokenID)
	if errors.Is(err, mongo.ErrNoDocuments) || (err == nil && in.Project != "" && token.Authority.Project != in.Project) {
		return fault("NOT_FOUND", "Credential not found for this Agent.")
	}
	if err != nil || !token.Active {
		return err
	}
	project, err := s.fenceLeaseProject(ctx, storage.ProjectKey{Tenant: in.Tenant, Project: token.Authority.Project})
	if err != nil {
		return err
	}
	filter := bson.D{{Key: "_id", Value: token.ID}, {Key: "active", Value: true}}
	out, err := s.db.Collection(credentialCollection).UpdateOne(ctx, filter, credentialRevocation(project))
	if err != nil {
		return err
	}
	if out.MatchedCount != 1 {
		return errors.New("MongoDB credential changed while being revoked")
	}
	return s.appendLeaseEvent(ctx, &project, "", agent.Actor, "agent_credential_revoked", "disabled")
}

func credentialRevocation(project projectState) bson.D {
	return authorityTimeUpdate("revoked_at", revocationBeforeMillisField, project.LeaseClock, bson.D{{Key: "active", Value: false}})
}

// RevokeRuntimeAgent disables the identity and fences all of its current credentials and recovery tickets.
func (s *Store) RevokeRuntimeAgent(ctx context.Context, tenant, ownerCredential, target string) error {
	return s.DeactivateRuntimeAgent(ctx, storage.RuntimeAgentDeactivation{Tenant: tenant, OwnerCredential: ownerCredential, AgentID: target})
}

func (s *Store) DeactivateRuntimeAgent(ctx context.Context, cmd storage.RuntimeAgentDeactivation) error {
	in := storage.RuntimeCredentialChange{Tenant: cmd.Tenant, OwnerCredential: cmd.OwnerCredential, AgentID: cmd.AgentID}
	if !validCredentialTarget(in) {
		return fault("VALIDATION", "Supply a valid non-Owner Agent.")
	}
	operationID := cmd.RequestID
	if operationID == "" {
		operationID = cmd.AgentID
	}
	_, err := runTenantMutation(ctx, s, tenantWriteScope(cmd.Tenant), operationID, func(ctx context.Context) (struct{}, error) {
		agent, err := s.fenceManagedAgent(ctx, in)
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, cmd.Record(ctx, agent.Home, credentialReceipts{store: s, tenant: cmd.Tenant}, func() error {
			return s.deactivateRuntimeAgent(ctx, agent)
		})
	})
	return err
}

func (s *Store) deactivateRuntimeAgent(ctx context.Context, agent managedAgent) error {
	project, err := s.fenceLeaseProject(ctx, storage.ProjectKey{Tenant: agent.ID.Tenant, Project: agent.Home})
	if err != nil {
		return err
	}
	filter := append(agentCredentialFilter(agent.ID), bson.E{Key: "active", Value: true})
	revoked, err := s.db.Collection(credentialCollection).UpdateMany(ctx, filter, credentialRevocation(project))
	if err != nil || (!agent.Active && revoked.ModifiedCount == 0) {
		return err
	}
	if err := s.advanceAgentGrantEpochs(ctx, agent.ID); err != nil {
		return err
	}
	if _, err := s.db.Collection(agentCollection).UpdateByID(ctx, agent.ID,
		bson.D{{Key: "$set", Value: bson.D{{Key: "active", Value: false}}}}); err != nil {
		return err
	}
	return s.appendLeaseEvent(ctx, &project, "", agent.ID.Actor, "agent_revoked", "disabled")
}
