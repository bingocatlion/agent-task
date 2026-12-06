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

var _ storage.RuntimeRegistrations = (*Store)(nil)

// ExpireRuntimeRegistrations closes one bounded batch for the oldest due project.
func (s *Store) ExpireRuntimeRegistrations(ctx context.Context, tenant string) (int64, error) {
	if !identifier.MatchString(tenant) {
		return 0, fault("VALIDATION", "Supply a valid tenant.")
	}
	var candidate registrationDocument
	filter := bson.D{{Key: "_id.tenant", Value: tenant}, expirableRegistrationState(),
		{Key: "value.expires", Value: bson.D{{Key: "$type", Value: "date"}}},
		{Key: "$expr", Value: bson.D{{Key: "$lte", Value: bson.A{"$value.expires", "$$NOW"}}}}}
	query := options.FindOne().SetSort(registrationExpiryOrder())
	err := s.db.Collection(registrationCollection).FindOne(ctx, filter, query).Decode(&candidate)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return 0, nil
	}
	if err != nil {
		return 0, probeError(ctx, "MongoDB could not discover expired registrations")
	}
	if candidate.ID.Tenant != tenant || !candidate.valid(candidate.ID) || !candidate.expirable() {
		return 0, errors.New("MongoDB registration expiry candidate has invalid coordinates")
	}
	key := storage.ProjectKey{Tenant: tenant, Project: candidate.Value.Project}
	return runExpiryBatch(ctx, s, keyForProject(key), "registration_expired", func(ctx context.Context, batch *expiryBatch) (int64, error) {
		project, err := s.fenceLeaseProject(ctx, key)
		if err != nil {
			return 0, err
		}
		return s.expireProjectRegistrations(ctx, project, batch)
	})
}

func (s *Store) expireProjectRegistrations(ctx context.Context, project projectState, batch *expiryBatch) (int64, error) {
	filter := append(registrationProjectFilter(project.ID), expirableRegistrationState(),
		bson.E{Key: "value.expires", Value: bson.D{{Key: "$lte", Value: project.LeaseClock}}})
	query := options.Find().SetSort(registrationExpiryOrder()).SetLimit(storage.RegistrationPageSize)
	collection := s.db.Collection(registrationCollection)
	rows, err := findRuntimeRows[registrationDocument](ctx, collection, filter, query)
	if err != nil || len(rows) == 0 {
		return 0, err
	}
	ids := make([]registrationID, 0, len(rows))
	for _, row := range rows {
		if row.ID.Tenant != project.ID.Tenant || row.Value.Project != project.ID.Project || !row.valid(row.ID) ||
			!row.expirable() || row.Value.Expires.After(project.LeaseClock) {
			return 0, errors.New("MongoDB expiration page contains an invalid registration")
		}
		ids = append(ids, row.ID)
	}
	count := int64(len(ids))
	filter = append(filter, bson.E{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}})
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "value.state", Value: registrationExpired},
		{Key: "value.updated", Value: project.LeaseClock.UTC()}, {Key: "needs_review", Value: false}}},
		{Key: "$unset", Value: bson.D{{Key: "updated_submillis", Value: ""}}}}
	result, err := collection.UpdateMany(ctx, filter, update)
	if err != nil {
		return 0, err
	}
	if result.MatchedCount != count {
		return 0, errors.New("MongoDB registration expiry targets changed inside the fenced batch")
	}
	return count, s.appendRegistrationExpiryEvents(ctx, project, ids, batch)
}

func (s *Store) appendRegistrationExpiryEvents(ctx context.Context, project projectState, ids []registrationID, batch *expiryBatch) error {
	count := int64(len(ids))
	if project.EventCursor < 0 || project.EventCursor > math.MaxInt64-count {
		return errors.New("MongoDB project event cursor is invalid or exhausted")
	}
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "event_cursor", Value: count}}}}
	result, err := s.db.Collection(projectCollection).UpdateByID(ctx, project.ID, update)
	if err != nil {
		return err
	}
	if result.MatchedCount != 1 {
		return errors.New("MongoDB registration expiry lost its project")
	}
	events := make([]eventDocument, 0, len(ids))
	for i, id := range ids {
		cursor := project.EventCursor + int64(i) + 1
		value := storage.RuntimeProjectEvent{Cursor: cursor, Actor: id.Registration, Kind: "registration_expired",
			Status: registrationExpired, At: project.LeaseClock}
		id := eventID{Scope: project.ID, Cursor: cursor}
		events = append(events, eventDocument{ID: id, Value: value, ExpiryBatch: batch.witness(id)})
	}
	_, err = s.db.Collection(eventCollection).InsertMany(ctx, events)
	return err
}

func expirableRegistrationState() bson.E {
	return bson.E{Key: "value.state", Value: bson.D{{Key: "$in", Value: bson.A{registrationPending, registrationApproved}}}}
}

func registrationExpiryOrder() bson.D {
	return bson.D{{Key: "value.expires", Value: 1}, {Key: "expires_before_millisecond", Value: -1}, {Key: "_id.registration", Value: 1}}
}
