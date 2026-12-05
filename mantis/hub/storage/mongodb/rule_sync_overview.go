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

const ruleSyncOverviewLimit = 200

// ListRuntimeRuleSyncReceipts returns the visible recent workspace reports.
func (s *Store) ListRuntimeRuleSyncReceipts(ctx context.Context, key storage.ProjectKey, token string) ([]storage.RuleSyncReceipt, error) {
	if !validProjectKey(key) {
		return nil, fault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuleSyncReceipt, error) {
		actor, p, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return nil, err
		}
		return s.listRuleSyncReceipts(ctx, p.ID, actor)
	})
}

func (s *Store) listRuleSyncReceipts(ctx context.Context, p projectID, actor storage.RuntimeActor) ([]storage.RuleSyncReceipt, error) {
	filter := projectTaskFilter(p)
	if !actor.Owner {
		filter = append(filter, bson.E{Key: "_id.principal", Value: actor.ID})
	}
	sort := bson.D{{Key: "value.syncedat", Value: -1}, {Key: "synced_submillis", Value: -1}, {Key: "_id.repository", Value: 1}, {Key: "_id.principal", Value: 1},
		{Key: "_id.machine", Value: 1}, {Key: "_id.workspace", Value: 1}, {Key: "_id.target", Value: 1}}
	query := options.Find().SetSort(sort).SetLimit(ruleSyncOverviewLimit)
	rows, err := findRuntimeRows[ruleSyncDocument](ctx, s.db.Collection(ruleSyncCollection), filter, query)
	if err != nil {
		return nil, err
	}
	if len(rows) > ruleSyncOverviewLimit {
		return nil, errors.New("MongoDB returned too many workspace receipts")
	}
	out := make([]storage.RuleSyncReceipt, 0, len(rows))
	for _, row := range rows {
		if row.ID.Scope != p || !row.valid() || (!actor.Owner && row.ID.Principal != actor.ID) {
			return nil, errors.New("MongoDB returned an invalid or foreign workspace receipt")
		}
		row.Value.SyncedAt = ruleTime(row.Value.SyncedAt, row.SyncedSubmillis)
		out = append(out, row.Value)
	}
	return out, nil
}

// ListRuntimeRuleSyncStatuses evaluates each receipt under the reporter's current access.
func (s *Store) ListRuntimeRuleSyncStatuses(ctx context.Context, key storage.ProjectKey, token string,
	render storage.RuntimeRuleManifest) ([]storage.RuleSyncOverview, error) {
	if !validProjectKey(key) || render == nil {
		return nil, fault("VALIDATION", "Supply a valid workspace project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuleSyncOverview, error) {
		viewer, p, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return nil, err
		}
		rows, err := s.listRuleSyncReceipts(ctx, p.ID, viewer)
		if err != nil {
			return nil, err
		}
		return s.ruleSyncOverviews(ctx, p, viewer, rows, render)
	})
}

type ruleSyncRollupKey struct{ principal, repo, target, mode string }

func (s *Store) ruleSyncOverviews(ctx context.Context, p projectState, viewer storage.RuntimeActor,
	rows []storage.RuleSyncReceipt, render storage.RuntimeRuleManifest) ([]storage.RuleSyncOverview, error) {
	actors := map[string]storage.RuntimeActor{viewer.ID: viewer}
	digests := map[ruleSyncRollupKey]string{}
	out := make([]storage.RuleSyncOverview, 0, len(rows))
	for _, row := range rows {
		reporter, found := actors[row.Principal]
		if !found {
			var err error
			reporter, err = s.readRuleSyncReporter(ctx, p.ID, row.Principal)
			if err != nil {
				return nil, err
			}
			actors[row.Principal] = reporter
		}
		coord := ruleSyncRollupKey{principal: row.Principal, repo: row.RepositoryID, target: row.Target, mode: row.ClaudeMode}
		digest, found := digests[coord]
		if !found && reporter.ID != "" {
			var err error
			digest, err = s.currentRuleSyncDigest(ctx, p, reporter, row.RuleSyncScope, render, false)
			if err != nil {
				var fault *storage.TaskClaimError
				if !errors.As(err, &fault) || fault.Code != "NOT_FOUND" {
					return nil, err
				}
			}
			digests[coord] = digest
		}
		state := "unavailable"
		if digest != "" {
			state = "out_of_date"
			if digest == row.ManifestDigest {
				state = "current"
			}
		}
		out = append(out, storage.RuleSyncOverview{Receipt: row, State: state})
	}
	return out, nil
}

func (s *Store) readRuleSyncReporter(ctx context.Context, p projectID, principal string) (storage.RuntimeActor, error) {
	var empty storage.RuntimeActor
	agent := agentID{Tenant: p.Tenant, Actor: principal}
	var person managedAgent
	filter := bson.D{{Key: "_id", Value: agent}, {Key: "active", Value: true}, {Key: "owner", Value: bson.D{{Key: "$ne", Value: true}}}}
	err := s.readAuthority(ctx, agentCollection, filter, &person)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return empty, nil
	}
	if err != nil {
		return empty, err
	}
	if person.ID != agent || !person.Active {
		return empty, errors.New("MongoDB returned an invalid workspace reporter")
	}
	id := grantID{Tenant: p.Tenant, Project: p.Project, Actor: principal}
	var grant managedGrant
	err = s.readAuthority(ctx, grantCollection, bson.D{{Key: "_id", Value: id}, {Key: "active", Value: true}}, &grant)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return empty, nil
	}
	if err != nil {
		return empty, err
	}
	if grant.ID != id || !grant.Active || !validAgentScope(grant.Scope) || grant.CredentialEpoch < 0 {
		return empty, errors.New("MongoDB returned an invalid workspace reporter grant")
	}
	epoch := any(grant.CredentialEpoch)
	if grant.CredentialEpoch <= 1 {
		epoch = bson.D{{Key: "$in", Value: bson.A{nil, 0, 1}}}
	}
	filter = append(agentCredentialFilter(agent), bson.E{Key: "project", Value: p.Project},
		bson.E{Key: "active", Value: true}, bson.E{Key: "grant_epoch", Value: epoch},
		bson.E{Key: "policy", Value: bson.D{{Key: "$in", Value: bson.A{nil, ""}}}},
		bson.E{Key: "channel", Value: bson.D{{Key: "$in", Value: bson.A{storage.CredentialChannelBoth, storage.CredentialChannelREST, storage.CredentialChannelMCP}}}},
		bson.E{Key: "expires_at", Value: bson.D{{Key: "$type", Value: "date"}}},
		bson.E{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$expires_at", "$$NOW"}}}})
	err = s.db.Collection(credentialCollection).FindOne(ctx, filter,
		options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return empty, nil
	}
	return credentialActor(person, grant), err
}
