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

// ReadRuntimeProjectEvents returns a bounded ordered page under project authorization.
func (s *Store) ReadRuntimeProjectEvents(ctx context.Context, key storage.ProjectKey, credential string, after int64, checkCursor bool) (storage.RuntimeProjectEventPage, error) {
	if !identifier.MatchString(key.Tenant) || !identifier.MatchString(key.Project) || after < 0 {
		return storage.RuntimeProjectEventPage{}, fault("VALIDATION", "Supply a valid project and event cursor.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuntimeProjectEventPage, error) {
		_, project, err := s.readAuthorizedProject(ctx, key, credential)
		if err != nil {
			return storage.RuntimeProjectEventPage{}, err
		}
		if checkCursor && after > project.EventCursor {
			return storage.RuntimeProjectEventPage{}, fault("CURSOR_RESET", "The event cursor is no longer in this project history. Read a fresh snapshot.")
		}
		filter := bson.D{{Key: "_id.tenant", Value: key.Tenant}, {Key: "_id.project", Value: key.Project},
			{Key: "_id.cursor", Value: bson.D{{Key: "$gt", Value: after}}}}
		limit := int64(storage.ProjectEventPageSize)
		cursor, err := s.db.Collection(eventCollection).Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id.cursor", Value: 1}}).SetLimit(limit))
		if err != nil {
			return storage.RuntimeProjectEventPage{}, err
		}
		var docs []eventDocument
		if err := cursor.All(ctx, &docs); err != nil {
			return storage.RuntimeProjectEventPage{}, err
		}
		page := storage.RuntimeProjectEventPage{Items: make([]storage.RuntimeProjectEvent, 0, len(docs)), Next: after}
		for _, doc := range docs {
			if doc.ID.Scope != project.ID || doc.ID.Cursor != page.Next+1 || doc.Value.Cursor != doc.ID.Cursor || doc.ID.Cursor > project.EventCursor {
				return storage.RuntimeProjectEventPage{}, errors.New("MongoDB project event page has invalid coordinates")
			}
			page.Items = append(page.Items, doc.Value)
			page.Next = doc.ID.Cursor
		}
		return page, nil
	})
}

func (s *Store) readProject(ctx context.Context, id projectID) (projectState, error) {
	var project projectState
	err := s.db.Collection(projectCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&project)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = fault("NOT_FOUND", "Project not found.")
	} else if err == nil && (project.ID != id || project.EventCursor < 0) {
		err = errors.New("MongoDB project has invalid coordinates or event cursor")
	}
	return project, err
}
