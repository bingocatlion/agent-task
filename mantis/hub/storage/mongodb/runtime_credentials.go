// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/rand"
	"errors"
	"math"
	"strings"
	"time"
	"unicode"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

type managedAgent struct {
	ID         agentID `bson:"_id"`
	Name       string
	Home       string `bson:"home_project"`
	Active     bool
	Generation int64 `bson:"credential_generation"`
}

type managedGrant struct {
	ID              grantID `bson:"_id"`
	Scope           string
	Reviewer        bool
	Active          bool
	Version         int64
	CredentialEpoch int64 `bson:"credential_epoch"`
}

type credentialDocument struct {
	ID                        credentialID        `bson:"_id"`
	Authority                 credentialAuthority `bson:",inline"`
	TokenID                   string              `bson:"token_id,omitempty"`
	Generation                int64               `bson:"generation,omitempty"`
	Active                    bool
	Independent               bool       `bson:"independent,omitempty"`
	Label                     string     `bson:"label,omitempty"`
	Expires                   time.Time  `bson:"expires_at"`
	Revoked                   *time.Time `bson:"revoked_at,omitempty"`
	LastUsed                  *time.Time `bson:"last_used_at,omitempty"`
	ExpiresBeforeMillisecond  int        `bson:"expires_before_millisecond,omitempty"`
	RevokedBeforeMillisecond  int        `bson:"revoked_before_millisecond,omitempty"`
	LastUsedBeforeMillisecond int        `bson:"last_used_before_millisecond,omitempty"`
}

func validCredentialTarget(in storage.RuntimeCredentialChange) bool {
	return identifier.MatchString(in.Tenant) && identifier.MatchString(in.AgentID) && in.AgentID != "owner"
}

func (s *Store) fenceManagedAgent(ctx context.Context, in storage.RuntimeCredentialChange) (managedAgent, error) {
	var agent managedAgent
	owner, err := s.fenceActor(ctx, in.Tenant, "", in.OwnerCredential)
	if err != nil {
		return agent, err
	}
	if !owner.Owner {
		return agent, fault("FORBIDDEN", "Owner access is required.")
	}
	id := agentID{Tenant: in.Tenant, Actor: in.AgentID}
	err = s.fence(ctx, agentCollection, bson.D{{Key: "_id", Value: id}}, &agent)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return agent, fault("NOT_FOUND", "Agent not found.")
	}
	if err != nil {
		return agent, err
	}
	if agent.ID != id || agent.Generation < 0 {
		return agent, errors.New("MongoDB managed Agent has invalid coordinates or generation")
	}
	if agent.Home == "" {
		// BSON 001–005 stored the primary project only on the first credential.
		token, err := s.readAgentCredential(ctx, id, in.AgentID)
		if err != nil {
			return agent, err
		}
		agent.Home = token.Authority.Project
	}
	if !identifier.MatchString(agent.Home) {
		return agent, errors.New("MongoDB managed Agent has no primary project")
	}
	return agent, nil
}

func agentCredentialFilter(id agentID) bson.D {
	return bson.D{{Key: "_id.tenant", Value: id.Tenant}, {Key: "actor", Value: id.Actor}}
}

func (s *Store) readAgentCredential(ctx context.Context, id agentID, tokenID string) (credentialDocument, error) {
	filter := agentCredentialFilter(id)
	if tokenID == id.Actor {
		filter = append(filter, bson.E{Key: "$or", Value: bson.A{
			bson.D{{Key: "token_id", Value: tokenID}},
			bson.D{{Key: "token_id", Value: bson.D{{Key: "$exists", Value: false}}}},
		}})
	} else {
		filter = append(filter, bson.E{Key: "token_id", Value: tokenID})
	}
	var token credentialDocument
	if err := s.db.Collection(credentialCollection).FindOne(ctx, filter).Decode(&token); err != nil {
		return token, err
	}
	if err := normalizeAgentCredential(id, &token); err != nil {
		return token, err
	}
	if token.TokenID != tokenID {
		return token, errors.New("MongoDB credential ID does not match the requested token")
	}
	return token, nil
}

func normalizeAgentCredential(agent agentID, token *credentialDocument) error {
	if token.ID.Tenant != agent.Tenant || token.Authority.Actor != agent.Actor || !storage.ValidSHA256(token.ID.Digest) ||
		!identifier.MatchString(token.Authority.Project) || !validCredentialChannel(token.Authority.Channel) || token.Expires.IsZero() {
		return errors.New("MongoDB Agent credential has invalid coordinates")
	}
	if token.Generation == 0 && token.TokenID == "" && !token.Independent {
		token.Generation, token.TokenID = 1, agent.Actor
	}
	if token.Generation < 1 || !identifier.MatchString(token.TokenID) {
		return errors.New("MongoDB Agent credential has invalid generation or token ID")
	}
	return restoreCredentialTimes(token)
}

func validCredentialChannel(channel string) bool {
	return channel == storage.CredentialChannelBoth || channel == storage.CredentialChannelREST || channel == storage.CredentialChannelMCP
}

func validateCredentialIssuance(in storage.RuntimeCredentialChange) error {
	if !validCredentialTarget(in) || (in.Project != "" && !identifier.MatchString(in.Project)) ||
		(in.RequestID != "" && !identifier.MatchString(in.RequestID)) || len(in.NewCredential) < 16 || len(in.NewCredential) > 512 ||
		strings.ContainsAny(in.NewCredential, " \r\n\t") || in.Lifetime < time.Millisecond || in.Lifetime > storage.AgentCredentialMaxLifetime ||
		!validCredentialChannel(in.Channel) || len(in.Label) > 96 || !storage.ValidTaskText(in.Label) || strings.ContainsFunc(in.Label, unicode.IsControl) {
		return fault("VALIDATION", "Supply a valid Agent, credential, channel and lifetime.")
	}
	if _, err := storage.CredentialPermissions(in.PermissionPolicy); err != nil {
		return fault("VALIDATION", "Invalid credential permission policy.")
	}
	return nil
}

// IssueRuntimeCredential issues a project-bound token and its encrypted receipt atomically.
func (s *Store) IssueRuntimeCredential(ctx context.Context, in storage.RuntimeCredentialChange) (storage.RuntimeIssuedCredential, error) {
	var empty storage.RuntimeIssuedCredential
	if err := validateCredentialIssuance(in); err != nil {
		return empty, err
	}
	return runCredentialMutationWithContendedReceipt(ctx, s, tenantWriteScope(in.Tenant), in.RequestID, "", func(ctx context.Context) (storage.RuntimeIssuedCredential, error) {
		agent, err := s.fenceManagedAgent(ctx, in)
		if err != nil {
			return empty, err
		}
		if !agent.Active {
			return empty, fault("CONFLICT", "Reactivate this Agent before issuing another credential.")
		}
		project := in.Project
		if project == "" {
			project = agent.Home
		}
		grant, err := s.fenceCredentialGrant(ctx, agent.ID, project)
		if err != nil {
			return empty, err
		}
		state, err := s.fenceLeaseProject(ctx, storage.ProjectKey{Tenant: in.Tenant, Project: project})
		if err != nil {
			return empty, err
		}
		receipts := credentialReceipts{store: s, tenant: in.Tenant}
		return in.RecordIssuance(ctx, agent.Home, project, receipts, storage.CredentialRotationKey(in.OwnerCredential),
			func(prior storage.RuntimeIssuedCredential) (bool, error) {
				return s.activeIssuedCredential(ctx, agent.ID, state, grant, prior)
			},
			func() (storage.RuntimeIssuedCredential, error) {
				return s.issueRuntimeCredential(ctx, in, agent, state, grant)
			})
	})
}

func (s *Store) fenceCredentialGrant(ctx context.Context, agent agentID, project string) (managedGrant, error) {
	var grant managedGrant
	id := grantID{Tenant: agent.Tenant, Project: project, Actor: agent.Actor}
	err := s.fence(ctx, grantCollection, bson.D{{Key: "_id", Value: id}, {Key: "active", Value: true}}, &grant)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return grant, fault("FORBIDDEN", "An enabled project grant is required before issuing a credential.")
	}
	if err == nil && (grant.ID != id || !grant.Active || !validAgentScope(grant.Scope) || grant.CredentialEpoch < 0) {
		err = errors.New("MongoDB Agent project grant has invalid coordinates")
	}
	return grant, err
}

func (s *Store) activeIssuedCredential(ctx context.Context, agent agentID, project projectState, grant managedGrant,
	prior storage.RuntimeIssuedCredential) (bool, error) {
	filter := bson.D{{Key: "_id", Value: credentialID{Tenant: agent.Tenant, Digest: digestCredential(prior.Token)}},
		{Key: "actor", Value: agent.Actor}, {Key: "project", Value: project.ID.Project}, {Key: "token_id", Value: prior.TokenID},
		{Key: "generation", Value: prior.Generation}, {Key: "grant_epoch", Value: max(1, grant.CredentialEpoch)},
		{Key: "independent", Value: true}, {Key: "active", Value: true},
		{Key: "expires_at", Value: bson.D{{Key: "$gt", Value: project.LeaseClock}}}}
	err := s.db.Collection(credentialCollection).FindOne(ctx, filter, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}

func (s *Store) issueRuntimeCredential(ctx context.Context, in storage.RuntimeCredentialChange, agent managedAgent,
	project projectState, grant managedGrant) (storage.RuntimeIssuedCredential, error) {
	var empty storage.RuntimeIssuedCredential
	generation, err := s.advanceCredentialGeneration(ctx, agent)
	if err != nil {
		return empty, err
	}
	token := newRuntimeCredential(in, project, grant, generation)
	token.Independent = true
	if err := s.writeCredential(ctx, token); err != nil {
		return empty, err
	}
	result := storage.RuntimeIssuedCredential{RuntimeCredentialMetadata: storage.RuntimeCredentialMetadata{
		Actor: credentialActor(agent, grant), TokenID: token.TokenID, Generation: generation, Expires: token.Expires,
	}, Token: in.NewCredential}
	return result, s.appendLeaseEvent(ctx, &project, "", agent.ID.Actor, "agent_credential_issued", "active")
}

func newRuntimeCredential(in storage.RuntimeCredentialChange, project projectState, grant managedGrant, generation int64) credentialDocument {
	return credentialDocument{
		ID: credentialID{Tenant: in.Tenant, Digest: digestCredential(in.NewCredential)},
		Authority: credentialAuthority{Actor: in.AgentID, Project: project.ID.Project, Channel: in.Channel,
			Policy: in.PermissionPolicy, GrantEpoch: max(1, grant.CredentialEpoch)},
		TokenID: "token_" + rand.Text(), Generation: generation, Active: true, Label: in.Label,
		Expires: project.LeaseClock.Add(in.Lifetime).UTC().Truncate(time.Millisecond),
	}
}

func (s *Store) advanceCredentialGeneration(ctx context.Context, agent managedAgent) (int64, error) {
	if agent.Generation == math.MaxInt64 {
		return 0, errors.New("MongoDB credential generation is exhausted")
	}
	generation := max(1, agent.Generation) + 1
	fields := bson.D{{Key: "credential_generation", Value: generation}, {Key: "home_project", Value: agent.Home}, {Key: "active", Value: true}}
	result, err := s.db.Collection(agentCollection).UpdateByID(ctx, agent.ID, bson.D{{Key: "$set", Value: fields}})
	if err == nil && result.MatchedCount != 1 {
		err = errors.New("MongoDB credential Agent disappeared from the transaction")
	}
	return generation, err
}

func (s *Store) writeCredential(ctx context.Context, token credentialDocument) error {
	_, err := s.db.Collection(credentialCollection).InsertOne(ctx, token)
	if mongo.IsDuplicateKeyError(err) {
		return fault("CONFLICT", "Credential already exists.")
	}
	return err
}

func credentialActor(agent managedAgent, grant managedGrant) storage.RuntimeActor {
	return storage.RuntimeActor{ID: agent.ID.Actor, Name: agent.Name, Project: grant.ID.Project, Scope: grant.Scope, Reviewer: grant.Reviewer}
}
