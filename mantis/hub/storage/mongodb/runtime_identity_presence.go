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

func (s *Store) ReportRuntimeIdentityPresence(ctx context.Context, key storage.ProjectKey, credential string,
	in storage.IdentityPresenceCommand,
) (storage.IdentityPresenceReceipt, error) {
	if err := in.Validate(); err != nil {
		return storage.IdentityPresenceReceipt{}, err
	}
	if !validProjectKey(key) {
		return storage.IdentityPresenceReceipt{}, fault("VALIDATION", "Supply a valid tenant and project.")
	}
	project := keyForProject(key)
	return runCredentialMutationWithContendedReceipt(ctx, s, project, in.RequestID, "", func(ctx context.Context) (storage.IdentityPresenceReceipt, error) {
		actor, err := lookupRuntimeActor(ctx, key.Tenant, key.Project, credential, s.fence, false)
		if err != nil {
			return storage.IdentityPresenceReceipt{}, err
		}
		if actor.Owner || actor.CredentialPolicy != "" {
			return storage.IdentityPresenceReceipt{}, fault("FORBIDDEN", "Updating presence requires a project-wide Agent credential.")
		}
		var clock struct{ Now time.Time }
		err = s.db.Collection(projectCollection).FindOne(ctx, bson.D{{Key: "_id", Value: project}},
			options.FindOne().SetProjection(bson.D{{Key: "now", Value: "$$NOW"}})).Decode(&clock)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return storage.IdentityPresenceReceipt{}, fault("NOT_FOUND", "Project not found.")
		}
		if err != nil {
			return storage.IdentityPresenceReceipt{}, err
		}
		return in.Record(ctx, in.Key(actor.Project, actor.ID), credentialReceipts{store: s, tenant: key.Tenant}, clock.Now, func() error {
			id := agentID{Tenant: key.Tenant, Actor: actor.ID}
			result, err := s.db.Collection(agentCollection).UpdateByID(ctx, id,
				bson.D{{Key: "$set", Value: workerPresenceFields(in.Machine, in.Model)}})
			if err == nil && result.MatchedCount != 1 {
				return errors.New("MongoDB fenced Agent is missing")
			}
			return err
		})
	})
}
