// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const planDocumentCollection = "plan_documents"

type documentID struct {
	Project projectID `bson:",inline"`
	Change  string    `bson:"change"`
	Task    string    `bson:"task"`
	Name    string    `bson:"name"`
	Version int       `bson:"version"`
}

type documentRevision struct {
	ID      documentID           `bson:"_id"`
	Meta    storage.DocumentMeta `bson:"meta"`
	Content []byte               `bson:"content"`
}

func documentScopeFilter(p projectID, scope storage.DocumentScope) bson.D {
	return append(projectTaskFilter(p), bson.E{Key: "_id.change", Value: scope.Change}, bson.E{Key: "_id.task", Value: scope.TaskID})
}

func documentKey(p projectID, ref storage.DocumentRef) documentID {
	return documentID{Project: p, Change: ref.Change, Task: ref.TaskID, Name: ref.Name, Version: ref.Version}
}

func validDocumentRevision(p projectID, row documentRevision) bool {
	meta := row.Meta
	return row.ID == documentKey(p, meta.DocumentRef) && meta.Project == p.Project && identifier.MatchString(meta.Name) &&
		meta.Version > 0 && !meta.Created.IsZero() && meta.Size >= 0 && meta.Size <= storage.MaxPlanFileBytes && meta.MediaType != ""
}

func (s *Store) loadPlanDocument(ctx context.Context, p projectID, ref storage.DocumentRef) (documentRevision, error) {
	filter := append(documentScopeFilter(p, ref.DocumentScope), bson.E{Key: "_id.name", Value: ref.Name})
	if ref.Version > 0 {
		filter = bson.D{{Key: "_id", Value: documentKey(p, ref)}}
	}
	var row documentRevision
	query := options.FindOne().SetSort(bson.D{{Key: "_id.version", Value: -1}})
	err := s.db.Collection(planDocumentCollection).FindOne(ctx, filter, query).Decode(&row)
	if err == nil && (!validDocumentRevision(p, row) || row.Meta.Name != ref.Name || row.Meta.DocumentScope != ref.DocumentScope ||
		(ref.Version != 0 && row.Meta.Version != ref.Version)) {
		err = errors.New("MongoDB document revision has invalid coordinates")
	}
	return row, err
}

func documentContentBinding(meta storage.DocumentMeta) ([]byte, error) {
	fields := []any{"document-body/v1", meta.Change, meta.TaskID, meta.Name, meta.Version}
	return json.Marshal(withKnowledgeCreationTime(fields, meta.Created))
}

func (s *Store) openPlanDocument(row documentRevision) ([]byte, error) {
	if s.contentKeys == nil || len(row.Content) > row.Meta.Size+128 {
		return nil, errors.New("MongoDB document content envelope cannot be read")
	}
	binding, err := documentContentBinding(row.Meta)
	if err != nil {
		return nil, err
	}
	p := row.ID.Project
	raw, err := s.contentKeys.Open(planContentNamespace(p), p.Project, binding, row.Content)
	if err == nil && len(raw) != row.Meta.Size {
		clear(raw)
		return nil, errors.New("MongoDB document content does not match its stored size")
	}
	return raw, err
}

func (s *Store) publishPlanFile(ctx context.Context, project projectState, author, change string, file storage.ImportFile,
	body []byte) (storage.DocumentMeta, error) {
	ref := storage.DocumentRef{DocumentScope: storage.DocumentScope{Project: project.ID.Project, Change: change}, Name: file.Document}
	media := "text/markdown"
	if file.Path == "metadata.json" {
		media = "application/json"
	}
	return s.appendDocumentRevision(ctx, project, author, ref, media, body, true)
}

// appendDocumentRevision allocates or reuses a revision inside the project write transaction.
func (s *Store) appendDocumentRevision(ctx context.Context, p projectState, author string, ref storage.DocumentRef, media string,
	body []byte, reuse bool) (storage.DocumentMeta, error) {
	var empty storage.DocumentMeta
	ref.Version = 0
	prior, err := s.loadPlanDocument(ctx, p.ID, ref)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return empty, err
	}
	if err == nil && reuse && prior.Meta.MediaType == media && prior.Meta.Size == len(body) {
		existing, err := s.openPlanDocument(prior)
		if err != nil {
			return empty, err
		}
		equal := bytes.Equal(existing, body)
		clear(existing)
		if equal {
			return prior.Meta, nil
		}
	}
	if prior.Meta.Version == math.MaxInt {
		return empty, errors.New("MongoDB document version is exhausted")
	}
	ref.Version = prior.Meta.Version + 1
	meta := storage.DocumentMeta{DocumentRef: ref, MediaType: media, Author: author, Created: p.LeaseClock.UTC(), Size: len(body)}
	binding, err := documentContentBinding(meta)
	if err != nil {
		return empty, err
	}
	sealed, err := s.contentKeys.Seal(planContentNamespace(p.ID), p.ID.Project, binding, body)
	if err != nil {
		return empty, err
	}
	row := documentRevision{ID: documentKey(p.ID, ref), Meta: meta, Content: sealed}
	_, err = s.db.Collection(planDocumentCollection).InsertOne(ctx, row)
	return meta, err
}
