// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

// ListRuntimeProjectGrants returns the Agent's active and historical project grants.
func (s *Store) ListRuntimeProjectGrants(ctx context.Context, in storage.RuntimeCredentialChange) ([]storage.AgentProjectGrant, error) {
	if !validCredentialTarget(in) {
		return nil, fault("VALIDATION", "Supply a valid Agent.")
	}
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.AgentProjectGrant, error) {
		agent, err := s.fenceManagedAgent(ctx, in)
		if err != nil {
			return nil, err
		}
		filter := bson.D{{Key: "_id.tenant", Value: agent.ID.Tenant}, {Key: "_id.actor", Value: agent.ID.Actor}}
		query := options.Find().SetSort(bson.D{{Key: "_id.project", Value: 1}})
		rows, err := findRuntimeRows[managedGrant](ctx, s.db.Collection(grantCollection), filter, query)
		if err != nil {
			return nil, err
		}
		out := make([]storage.AgentProjectGrant, 0, len(rows))
		for _, row := range rows {
			if row.ID.Tenant != agent.ID.Tenant || row.ID.Actor != agent.ID.Actor ||
				!identifier.MatchString(row.ID.Project) || !validAgentScope(row.Scope) || row.Version < 0 || row.CredentialEpoch < 0 {
				return nil, errors.New("MongoDB Agent project grant has invalid coordinates")
			}
			out = append(out, grantMetadata(row, agent.Home))
		}
		return out, nil
	})
}

func grantMetadata(row managedGrant, home string) storage.AgentProjectGrant {
	return storage.AgentProjectGrant{Project: row.ID.Project, Scope: row.Scope, Reviewer: row.Reviewer, Enabled: row.Active,
		Primary: row.ID.Project == home, Version: max(row.Version, 1)}
}

// PutRuntimeProjectGrant versions one grant and retires credentials and branch access for that project on disable.
func (s *Store) PutRuntimeProjectGrant(ctx context.Context, in storage.RuntimeCredentialChange, input storage.AgentProjectGrant, expected int64) (storage.AgentProjectGrant, error) {
	var empty storage.AgentProjectGrant
	if !validCredentialTarget(in) || !identifier.MatchString(in.Project) || expected < 0 ||
		(input.Enabled && !validAgentScope(input.Scope)) {
		return empty, fault("VALIDATION", "Supply a valid project, Agent and grant version.")
	}
	input.Project = in.Project
	cmd := storage.ProjectGrantCommand{AgentID: in.AgentID, Grant: input, ExpectedVersion: expected, RequestID: in.RequestID}
	return runCredentialMutationWithContendedReceipt(ctx, s, tenantWriteScope(in.Tenant), in.RequestID, "", func(ctx context.Context) (storage.AgentProjectGrant, error) {
		agent, err := s.fenceManagedAgent(ctx, in)
		if err != nil {
			return empty, err
		}
		return cmd.Record(ctx, credentialReceipts{store: s, tenant: in.Tenant}, func() (storage.AgentProjectGrant, error) {
			return s.changeProjectGrant(ctx, in, agent, cmd)
		})
	})
}

func (s *Store) changeProjectGrant(ctx context.Context, in storage.RuntimeCredentialChange, agent managedAgent,
	cmd storage.ProjectGrantCommand) (storage.AgentProjectGrant, error) {
	var empty storage.AgentProjectGrant
	id := grantID{Tenant: in.Tenant, Project: in.Project, Actor: in.AgentID}
	scope := bson.D{{Key: "_id", Value: id}}
	var row managedGrant
	err := s.fence(ctx, grantCollection, scope, &row)
	found := err == nil
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return empty, err
	}
	if !found {
		row.ID = id
	} else if row.ID != id || !validAgentScope(row.Scope) || row.Version < 0 || row.CredentialEpoch < 0 {
		return empty, errors.New("MongoDB Agent project grant has invalid coordinates or version")
	}
	return s.applyGrantChange(ctx, agent, row, found, cmd.Grant, cmd.ExpectedVersion)
}

func (s *Store) applyGrantChange(ctx context.Context, agent managedAgent, row managedGrant, found bool,
	input storage.AgentProjectGrant, expected int64) (storage.AgentProjectGrant, error) {
	var empty storage.AgentProjectGrant
	prior := grantMetadata(row, agent.Home)
	if !found {
		prior.Version = 0
	}
	if prior.Version != expected || (prior.Primary && !input.Enabled) {
		return empty, fault("CONFLICT", "The project grant version changed or the primary grant cannot be disabled.")
	}
	if !input.Enabled {
		if !found {
			return empty, fault("NOT_FOUND", "Project grant not found.")
		}
		input.Scope, input.Reviewer = prior.Scope, prior.Reviewer
	}
	if found && prior.Enabled == input.Enabled && prior.Scope == input.Scope && prior.Reviewer == input.Reviewer {
		return prior, nil
	}
	epoch := max(row.CredentialEpoch, 1)
	if prior.Version == math.MaxInt64 || (!input.Enabled && epoch == math.MaxInt64) {
		return empty, errors.New("MongoDB project grant version or epoch is exhausted")
	}
	project, err := s.fenceLeaseProject(ctx, storage.ProjectKey{Tenant: row.ID.Tenant, Project: row.ID.Project})
	if err != nil {
		return empty, err
	}
	kind, status := "agent_project_grant_updated", "active"
	if !input.Enabled {
		epoch++
		kind, status = "agent_project_grant_revoked", "disabled"
		filter := append(agentCredentialFilter(agent.ID), bson.E{Key: "project", Value: row.ID.Project}, bson.E{Key: "active", Value: true})
		if _, err := s.db.Collection(credentialCollection).UpdateMany(ctx, filter, credentialRevocation(project)); err != nil {
			return empty, err
		}
	}
	row.Scope, row.Reviewer, row.Active = input.Scope, input.Reviewer, input.Enabled
	row.Version, row.CredentialEpoch = prior.Version+1, epoch
	fields := bson.D{{Key: "scope", Value: row.Scope}, {Key: "reviewer", Value: row.Reviewer}, {Key: "active", Value: row.Active},
		{Key: "version", Value: row.Version}, {Key: "credential_epoch", Value: row.CredentialEpoch}}
	if _, err := s.db.Collection(grantCollection).UpdateByID(ctx, row.ID, bson.D{{Key: "$set", Value: fields}},
		options.UpdateOne().SetUpsert(true)); err != nil {
		return empty, err
	}
	if !row.Active || (found && !prior.Enabled) {
		if err := s.removeProjectRefGrants(ctx, project.ID, agent.ID.Actor); err != nil {
			return empty, err
		}
	}
	if policy := project.RunnerPolicy; policy != nil && policy.Value.AgentID == agent.ID.Actor &&
		(!row.Active || row.Reviewer || row.Scope == "read") {
		if _, err := s.disableRunnerPolicy(ctx, &project, agent.ID.Actor); err != nil {
			return empty, err
		}
	}
	return grantMetadata(row, agent.Home), s.appendLeaseEvent(ctx, &project, "", agent.ID.Actor, kind, status)
}

func (s *Store) advanceAgentGrantEpochs(ctx context.Context, agent agentID) error {
	filter := bson.D{{Key: "_id.tenant", Value: agent.Tenant}, {Key: "_id.actor", Value: agent.Actor}}
	prior := bson.D{{Key: "$max", Value: bson.A{"$credential_epoch", int64(1)}}}
	next := bson.D{{Key: "$toLong", Value: bson.D{{Key: "$add", Value: bson.A{prior, int64(1)}}}}}
	update := mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "credential_epoch", Value: next}}}}}
	_, err := s.db.Collection(grantCollection).UpdateMany(ctx, filter, update)
	return err
}
