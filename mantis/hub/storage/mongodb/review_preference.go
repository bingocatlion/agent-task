// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

type taskPreference struct {
	Agent                  string    `bson:"agent"`
	Until                  time.Time `bson:"until"`
	UntilBeforeMillisecond int       `bson:"until_before_millisecond,omitempty"`
}

// reservedForAnotherWorker checks whether the review preference still has an eligible holder.
func (s *Store) reservedForAnotherWorker(ctx context.Context, project projectState, task taskDocument, claimant string) (bool, error) {
	pref := task.Preference
	if pref == nil || pref.Agent == claimant {
		return false, nil
	}
	until, err := exactAuthorityTime(pref.Until, pref.UntilBeforeMillisecond)
	if err != nil || !until.After(project.LeaseClock) {
		return false, err
	}
	key := project.ID
	agent := agentID{Tenant: key.Tenant, Actor: pref.Agent}
	err = s.db.Collection(agentCollection).FindOne(ctx, bson.D{{Key: "_id", Value: agent}, {Key: "active", Value: true}},
		options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var grant managedGrant
	id := grantID{Tenant: key.Tenant, Project: key.Project, Actor: pref.Agent}
	err = s.db.Collection(grantCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "active", Value: true}}).Decode(&grant)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if grant.Reviewer || (grant.Scope != "write" && grant.Scope != "admin") {
		return false, nil
	}
	return s.hasPreferredClaimCredential(ctx, project, task.ID.Task, pref.Agent, grant.CredentialEpoch)
}

// hasPreferredClaimCredential allows eligible replacement credentials after a token is revoked.
func (s *Store) hasPreferredClaimCredential(ctx context.Context, project projectState, task, agent string, epoch int64) (bool, error) {
	filter := bson.D{{Key: "_id.tenant", Value: project.ID.Tenant}, {Key: "project", Value: project.ID.Project},
		{Key: "actor", Value: agent}, {Key: "active", Value: true},
		{Key: "expires_at", Value: bson.D{{Key: "$gt", Value: project.LeaseClock}}}}
	cursor, err := s.db.Collection(credentialCollection).Find(ctx, filter,
		options.Find().SetProjection(bson.D{{Key: "_id", Value: 0}, {Key: "channel", Value: 1}, {Key: "policy", Value: 1}, {Key: "grant_epoch", Value: 1}}))
	if err != nil {
		return false, err
	}
	defer func() { _ = cursor.Close(ctx) }()
	claim := storage.WithTaskCredentialOperation(ctx, project.ID.Project, task, storage.CredentialTaskClaim)
	for cursor.Next(ctx) {
		var token credentialAuthority
		if err := cursor.Decode(&token); err != nil {
			return false, err
		}
		if !currentGrantEpoch(token.GrantEpoch, epoch) {
			continue
		}
		for _, channel := range []string{storage.CredentialChannelREST, storage.CredentialChannelMCP} {
			check := storage.WithCredentialRequestChannel(claim, channel)
			if storage.AllowsCredentialChannel(check, token.Channel) && storage.AllowsCredentialOperation(check, token.Policy, project.ID.Project) {
				return true, nil
			}
		}
	}
	return false, cursor.Err()
}
