// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

// ReportRuntimeIdentity provides whoami and active task recovery references.
func (s *Store) ReportRuntimeIdentity(ctx context.Context, tenant, credential string, presence storage.RuntimePresence) (storage.RuntimeIdentityReport, error) {
	if !identifier.MatchString(tenant) || !storage.ValidTaskText(presence.Machine, presence.Model) ||
		len(presence.Machine) > 128 || len(presence.Model) > 128 {
		return storage.RuntimeIdentityReport{}, fault("VALIDATION", "Supply a valid tenant and machine and model text of at most 128 bytes.")
	}
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuntimeIdentityReport, error) {
		actor, err := lookupRuntimeActor(ctx, tenant, "", credential, s.fence, true)
		if err != nil {
			return storage.RuntimeIdentityReport{}, err
		}
		out := storage.RuntimeIdentityReport{Actor: actor}
		if actor.Owner {
			return out, nil
		}
		project := projectID{Tenant: tenant, Project: actor.Project}
		if _, err := s.readProject(ctx, project); err != nil {
			return storage.RuntimeIdentityReport{}, err
		}
		if actor.CredentialPolicy != "" && presence != (storage.RuntimePresence{}) {
			return storage.RuntimeIdentityReport{}, fault("FORBIDDEN", "This credential cannot update Agent presence.")
		}
		if err := s.observeRuntimeIdentity(ctx, project, actor, credential, presence); err != nil {
			return storage.RuntimeIdentityReport{}, err
		}
		if actor.CredentialPolicy != "" {
			return out, nil
		}
		if actor.Scope == "read" || actor.Reviewer {
			return out, nil
		}
		out.ActiveClaims, err = s.readActiveLeaseReferences(ctx, project, actor.ID)
		return out, err
	})
}

func (s *Store) observeRuntimeIdentity(ctx context.Context, project projectID, actor storage.RuntimeActor,
	credential string, presence storage.RuntimePresence) error {
	if s.writeAdmission {
		lane, found, err := s.readTenantWriteLane(ctx, tenantWriteLane(project))
		if err != nil {
			return err
		}
		if !found {
			return errors.New("MongoDB project observation has no tenant write lane")
		}
		if lane.Phase != tenantWriteOpen {
			return nil
		}
		if err := s.admitTenantWrite(ctx, tenantWriteLane(project)); err != nil {
			return err
		}
	}
	if err := s.observeIdentityCredential(ctx, project.Tenant, credential); err != nil {
		return err
	}
	if actor.CredentialPolicy == "" {
		if fields := workerPresenceFields(presence.Machine, presence.Model); len(fields) != 0 {
			id := agentID{Tenant: project.Tenant, Actor: actor.ID}
			_, err := s.db.Collection(agentCollection).UpdateByID(ctx, id, bson.D{{Key: "$set", Value: fields}})
			return err
		}
	}
	return nil
}

func (s *Store) observeIdentityCredential(ctx context.Context, tenant, credential string) error {
	cutoff := bson.D{{Key: "$subtract", Value: bson.A{"$$NOW", storage.AgentCredentialObservationInterval.Milliseconds()}}}
	filter := bson.D{{Key: "_id", Value: credentialID{Tenant: tenant, Digest: digestCredential(credential)}},
		{Key: "$or", Value: bson.A{bson.D{{Key: "last_used_at", Value: bson.D{{Key: "$exists", Value: false}}}},
			bson.D{{Key: "$expr", Value: bson.D{{Key: "$lte", Value: bson.A{"$last_used_at", cutoff}}}}}}}}
	update := bson.D{{Key: "$currentDate", Value: bson.D{{Key: "last_used_at", Value: true}}},
		{Key: "$unset", Value: bson.D{{Key: lastUseBeforeMillisField, Value: ""}}}}
	_, err := s.db.Collection(credentialCollection).UpdateOne(ctx, filter, update)
	return err
}

func (s *Store) readActiveLeaseReferences(ctx context.Context, project projectID, actor string) ([]storage.RuntimeLeaseReference, error) {
	query := options.Find().SetSort(bson.D{{Key: "value.leaseuntil", Value: 1}, {Key: "_id.task", Value: 1}}).
		SetProjection(bson.D{{Key: "value.id", Value: 1}, {Key: "value.project", Value: 1}, {Key: "value.holder", Value: 1},
			{Key: "value.status", Value: 1}, {Key: "value.attempt", Value: 1}, {Key: "value.generation", Value: 1},
			{Key: "value.leaseuntil", Value: 1}, {Key: "value.notes", Value: 1}})
	filter := append(activeRuntimeLeaseFilter(project, actor), unoccupiedRunnerTask())
	rows, err := findRuntimeRows[taskDocument](ctx, s.db.Collection(taskCollection), filter, query)
	if err != nil {
		return nil, err
	}
	out := make([]storage.RuntimeLeaseReference, 0, len(rows))
	for _, row := range rows {
		task := row.Value
		if row.ID.Scope != project || task.Project != project.Project || task.ID != row.ID.Task ||
			task.Holder != actor || task.Status != "doing" || task.LeaseUntil == nil || task.Generation <= 0 {
			return nil, errors.New("MongoDB active task lease has invalid coordinates")
		}
		ref := storage.RuntimeLeaseReference{TaskID: task.ID, Attempt: int(task.Attempt),
			LeaseGeneration: task.Generation, LeaseUntil: task.LeaseUntil.UTC()}
		for _, note := range slices.Backward(task.Notes) {
			if note.Kind == "review_reject" {
				ref.ReviewFeedback = note.Body
				break
			}
		}
		out = append(out, ref)
	}
	return out, nil
}
