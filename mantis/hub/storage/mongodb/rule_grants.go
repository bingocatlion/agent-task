// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"fmt"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const ruleGrantCollection = "rule_grants"

type ruleGrantID struct {
	Agent    grantID `bson:",inline"`
	Resource string  `bson:"resource"`
	Target   string  `bson:"target"`
	Action   string  `bson:"action"`
	Channel  string  `bson:"channel"`
}

type ruleGrantDocument struct {
	ID         ruleGrantID `bson:"_id"`
	Credential string      `bson:"credential"`
	Enabled    bool        `bson:"enabled"`
	Version    int64       `bson:"version"`
}

func (id ruleGrantID) valid() bool {
	return identifier.MatchString(id.Agent.Tenant) && identifier.MatchString(id.Agent.Project) &&
		identifier.MatchString(id.Agent.Actor) && id.Agent.Actor != "owner" && identifier.MatchString(id.Target) && validRuleGrantChannel(id.Channel) &&
		((id.Resource == storage.RuleSetResource && id.Action == storage.EditRuleDraft) ||
			(id.Resource == storage.ProjectRuleResource && id.Action == storage.EditRuleOverride && id.Target == id.Agent.Project))
}

func validRuleGrantChannel(channel string) bool {
	return channel == storage.CredentialChannelMCP || channel == storage.CredentialChannelREST
}

func (row ruleGrantDocument) public() storage.RuleGrant {
	id := row.ID
	return storage.RuleGrant{RuleGrantActor: storage.RuleGrantActor{Project: id.Agent.Project, AgentID: id.Agent.Actor},
		Resource: id.Resource, ResourceID: id.Target, Action: id.Action, Channel: id.Channel, Enabled: row.Enabled, Version: row.Version}
}

// WriteRuntimeRuleGrant delegates or revokes access for the Agent's current primary credential.
func (s *Store) WriteRuntimeRuleGrant(ctx context.Context, tenant, token string, in storage.RuleGrantInput) (storage.RuleGrant, error) {
	var empty storage.RuleGrant
	id := ruleGrantID{Agent: grantID{Tenant: tenant, Project: in.Project, Actor: in.AgentID},
		Resource: in.Resource, Target: in.ResourceID, Action: in.Action, Channel: in.Channel}
	if !id.valid() || in.Enabled == nil || in.ExpectedVersion == nil || *in.ExpectedVersion < 0 || *in.ExpectedVersion == math.MaxInt64 {
		return empty, fault("VALIDATION", "Supply an Agent, rule resource, channel, enabled flag and expected grant version.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runCredentialMutationWithReceiptLookup(ctx, s, tenantWriteScope(tenant), in.RequestID, func(ctx context.Context) (storage.RuleGrant, error) {
		if in.RequestID != "" {
			actor, err := s.fenceActor(ctx, tenant, "", token)
			if err != nil {
				return empty, err
			}
			if !actor.Owner {
				return empty, fault("FORBIDDEN", "Owner access is required.")
			}
		}
		return in.Record(ctx, credentialReceipts{store: s, tenant: tenant}, func() (storage.RuleGrant, error) {
			key := storage.RuntimeCredentialChange{Tenant: tenant, OwnerCredential: token, AgentID: in.AgentID, Project: in.Project}
			target, err := s.fencePrimaryCredential(ctx, key)
			if err != nil {
				return empty, err
			}
			if target.project.ID != (projectID{Tenant: tenant, Project: in.Project}) {
				return empty, errors.New("MongoDB rule grant project does not match its authority")
			}
			if target.token.TokenID == "" || (*in.Enabled && !target.active()) {
				return empty, fault("CONFLICT", "Only an active credential can receive a rule grant.")
			}
			if id.Resource == storage.RuleSetResource {
				if _, err := s.readRuleSet(ctx, ruleSetID{Tenant: tenant, Slug: id.Target}); err != nil {
					return empty, err
				}
			}
			row := ruleGrantDocument{ID: id, Credential: target.token.ID.Digest, Enabled: *in.Enabled, Version: *in.ExpectedVersion + 1}
			if err := s.saveRuleGrant(ctx, row, *in.ExpectedVersion); err != nil {
				return empty, err
			}
			detail := fmt.Sprintf("%s/%s/%s/%s/%t", in.AgentID, id.Target, id.Action, id.Channel, row.Enabled)
			return row.public(), s.appendLeaseEvent(ctx, &target.project, "", "owner", "rule.grant_changed", detail)
		})
	})
}

func (s *Store) saveRuleGrant(ctx context.Context, row ruleGrantDocument, prior int64) error {
	collection := s.db.Collection(ruleGrantCollection)
	const changed = "Rule grant changed. Read its current version before editing."
	if prior == 0 {
		_, err := collection.InsertOne(ctx, row)
		if mongo.IsDuplicateKeyError(err) {
			return fault("VERSION_CONFLICT", changed)
		}
		return err
	}
	filter := bson.D{{Key: "_id", Value: row.ID}, {Key: "credential", Value: row.Credential}, {Key: "version", Value: prior}}
	result, err := collection.ReplaceOne(ctx, filter, row)
	if err == nil && result.MatchedCount != 1 {
		return fault("VERSION_CONFLICT", changed)
	}
	return err
}

// ListRuntimeRuleGrants returns the current primary's policy history to the Owner.
func (s *Store) ListRuntimeRuleGrants(ctx context.Context, tenant, token string, in storage.RuleGrantActor) ([]storage.RuleGrant, error) {
	key := storage.RuntimeCredentialChange{Tenant: tenant, OwnerCredential: token, AgentID: in.AgentID, Project: in.Project}
	if !validCredentialTarget(key) || !identifier.MatchString(in.Project) {
		return nil, fault("VALIDATION", "Supply a valid project and Agent.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuleGrant, error) {
		agent, err := s.fenceManagedAgent(ctx, key)
		if err != nil {
			return nil, err
		}
		out := []storage.RuleGrant{}
		if agent.Home != in.Project {
			return out, nil
		}
		primary, err := s.latestPrimaryCredential(ctx, agent.ID, in.Project)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		id := grantID{Tenant: tenant, Project: in.Project, Actor: in.AgentID}
		rows, err := s.readRuleGrants(ctx, id, primary.ID.Digest, "")
		for _, row := range rows {
			out = append(out, row.public())
		}
		return out, err
	})
}

// ReadRuntimeRuleGrantsForDiscovery reports which MCP edit actions may be advertised.
func (s *Store) ReadRuntimeRuleGrantsForDiscovery(ctx context.Context, tenant, token string) (storage.RuntimeActor, bool, bool, error) {
	type capability struct {
		actor           storage.RuntimeActor
		draft, override bool
	}
	if !identifier.MatchString(tenant) {
		return storage.RuntimeActor{}, false, false, fault("VALIDATION", "Supply a valid tenant.")
	}
	ctx = storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	out, err := runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (capability, error) {
		actor, err := lookupRuntimeActor(ctx, tenant, "", token, s.fence, true)
		if err != nil || actor.Owner || actor.CredentialPolicy != "" {
			return capability{actor: actor, draft: actor.Owner, override: actor.Owner}, err
		}
		id := grantID{Tenant: tenant, Project: actor.Project, Actor: actor.ID}
		rows, err := s.readRuleGrants(ctx, id, digestCredential(token), storage.CredentialChannelMCP)
		result := capability{actor: actor}
		for _, row := range rows {
			result.draft = result.draft || row.ID.Resource == storage.RuleSetResource
			result.override = result.override || row.ID.Resource == storage.ProjectRuleResource
		}
		return result, err
	})
	return out.actor, out.draft, out.override, err
}

func ruleGrantCredentialFilter(id grantID, digest string) bson.D {
	return bson.D{{Key: "_id.tenant", Value: id.Tenant}, {Key: "_id.project", Value: id.Project},
		{Key: "_id.actor", Value: id.Actor}, {Key: "credential", Value: digest}}
}

func (s *Store) readRuleGrants(ctx context.Context, id grantID, digest, channel string) ([]ruleGrantDocument, error) {
	filter := ruleGrantCredentialFilter(id, digest)
	if channel != "" {
		filter = append(filter, bson.E{Key: "_id.channel", Value: channel}, bson.E{Key: "enabled", Value: true})
	}
	sort := bson.D{{Key: "_id.resource", Value: 1}, {Key: "_id.target", Value: 1}, {Key: "_id.action", Value: 1}, {Key: "_id.channel", Value: 1}}
	rows, err := findRuntimeRows[ruleGrantDocument](ctx, s.db.Collection(ruleGrantCollection), filter, options.Find().SetSort(sort))
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		if row.ID.Agent != id || row.Credential != digest || !row.ID.valid() || row.Version <= 0 ||
			(channel != "" && (!row.Enabled || row.ID.Channel != channel)) {
			return nil, errors.New("MongoDB returned invalid or foreign rule grants")
		}
	}
	return rows, nil
}

func (s *Store) authorizeRuleDelegate(ctx context.Context, key storage.ProjectKey, token, resource, target, action string) (storage.RuntimeActor, error) {
	actor, err := lookupRuntimeActor(ctx, key.Tenant, "", token, s.fence, true)
	if err != nil || actor.Owner {
		return actor, err
	}
	if key.Project != "" && key.Project != actor.Project {
		return actor, fault("FORBIDDEN", "Project access denied.")
	}
	return actor, s.checkRuleDelegate(ctx, key.Tenant, token, actor, resource, target, action)
}

func (s *Store) checkRuleDelegate(ctx context.Context, tenant, token string, actor storage.RuntimeActor, resource, target, action string) error {
	id := ruleGrantID{Agent: grantID{Tenant: tenant, Project: actor.Project, Actor: actor.ID},
		Resource: resource, Target: target, Action: action, Channel: storage.CredentialRequestChannel(ctx)}
	denied := fault("FORBIDDEN", "This identity lacks a rule grant for the requested object and channel.")
	if actor.CredentialPolicy != "" || !id.valid() {
		return denied
	}
	digest := digestCredential(token)
	var row ruleGrantDocument
	filter := bson.D{{Key: "_id", Value: id}, {Key: "credential", Value: digest}, {Key: "enabled", Value: true}}
	err := s.fence(ctx, ruleGrantCollection, filter, &row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return denied
	}
	if err == nil && (row.ID != id || row.Credential != digest || !row.Enabled || row.Version <= 0) {
		return errors.New("MongoDB returned invalid rule delegation authority")
	}
	return err
}

func (s *Store) transferPrimaryRuleGrants(ctx context.Context, current, next credentialDocument) error {
	if current.TokenID == "" {
		return nil
	}
	id := grantID{Tenant: current.ID.Tenant, Project: current.Authority.Project, Actor: current.Authority.Actor}
	_, err := s.db.Collection(ruleGrantCollection).UpdateMany(ctx, ruleGrantCredentialFilter(id, current.ID.Digest),
		bson.D{{Key: "$set", Value: bson.D{{Key: "credential", Value: next.ID.Digest}}}})
	return err
}
