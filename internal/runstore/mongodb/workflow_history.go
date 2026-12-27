// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/workflowstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const workflowHistoryPageSize = 20

type workflowRevisionDoc struct {
	ID          string `bson:"_id"`
	WorkflowID  string `bson:"workflow_id"`
	Generic     bool   `bson:"generic"`
	Generation  int64  `bson:"generation"`
	ProjectID   string `bson:"project_id"`
	Revision    int    `bson:"revision"`
	Version     int    `bson:"version"`
	Name        string `bson:"name"`
	Payload     []byte `bson:"payload"`
	CreatedAtNS int64  `bson:"created_at_ns"`
}

func (doc workflowRevisionDoc) revision() domain.DefinitionRevision {
	return domain.DefinitionRevision{
		ID: doc.ID, Kind: "workflow", EntityID: doc.WorkflowID, Revision: doc.Revision,
		Version: doc.Version, Name: doc.Name, Summary: fmt.Sprintf("%s v%d #%d", doc.Name, doc.Version, doc.Revision),
		Payload: doc.Payload, CreatedAt: time.Unix(0, doc.CreatedAtNS).UTC(),
	}
}

func (doc workflowRevisionDoc) definition() (domain.WorkflowDefinition, error) {
	var wf domain.WorkflowDefinition
	if err := json.Unmarshal(doc.Payload, &wf); err != nil || wf.ID != doc.WorkflowID || wf.Generic != doc.Generic ||
		wf.ProjectID != doc.ProjectID || wf.Revision != doc.Revision || wf.Version != doc.Version {
		return domain.WorkflowDefinition{}, errors.New("invalid MongoDB workflow revision")
	}
	return wf, nil
}

func (r *WorkflowsRepo) snapshotWorkflowRevision(ctx context.Context, current workflowDoc, wf domain.WorkflowDefinition, at time.Time) error {
	data, err := json.Marshal(wf)
	if err != nil {
		return err
	}
	doc := workflowRevisionDoc{
		ID: bson.NewObjectID().Hex(), WorkflowID: current.ID.ID, Generic: current.ID.Generic, Generation: current.Generation,
		ProjectID: wf.ProjectID, Revision: wf.Revision, Version: wf.Version, Name: wf.Name, Payload: data, CreatedAtNS: at.UnixNano(),
	}
	_, err = r.db.Collection(workflowRevisions).InsertOne(ctx, doc)
	return err
}

func workflowHistoryScope(doc workflowDoc, projectID string) bson.D {
	return bson.D{{Key: "workflow_id", Value: doc.ID.ID}, {Key: "generic", Value: doc.ID.Generic},
		{Key: "generation", Value: doc.Generation}, {Key: "project_id", Value: projectID}}
}

func (r *WorkflowsRepo) workflowHistoryHead(ctx context.Context, id string, expected *domain.WorkflowDefinition) (workflowDoc, domain.WorkflowDefinition, error) {
	doc, err := r.resolveWorkflowDoc(ctx, id)
	if err != nil {
		return workflowDoc{}, domain.WorkflowDefinition{}, err
	}
	wf, err := doc.definition()
	if err != nil {
		return workflowDoc{}, domain.WorkflowDefinition{}, err
	}
	return doc, wf, workflowstore.CheckSnapshot(expected, wf)
}

func (r *WorkflowsRepo) WorkflowRevisions(workflowID string) []domain.DefinitionRevision {
	revisions, err := r.workflowRevisions(workflowID, nil)
	if err != nil {
		return []domain.DefinitionRevision{}
	}
	return revisions
}

func (r *WorkflowsRepo) WorkflowRevisionsForSnapshot(expected domain.WorkflowDefinition) ([]domain.DefinitionRevision, error) {
	return r.workflowRevisions(expected.ID, &expected)
}

func (r *WorkflowsRepo) workflowRevisions(workflowID string, expected *domain.WorkflowDefinition) ([]domain.DefinitionRevision, error) {
	revisions, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) ([]domain.DefinitionRevision, error) {
		doc, wf, err := r.workflowHistoryHead(ctx, workflowID, expected)
		if err != nil {
			return nil, err
		}
		filter := workflowHistoryScope(doc, wf.ProjectID)
		opts := options.Find().SetSort(bson.D{{Key: "revision", Value: -1}}).SetLimit(workflowHistoryPageSize)
		rows, err := r.db.Collection(workflowRevisions).Find(ctx, filter, opts)
		if err != nil {
			return nil, err
		}
		var docs []workflowRevisionDoc
		if err := rows.All(ctx, &docs); err != nil {
			return nil, err
		}
		out := make([]domain.DefinitionRevision, 0, len(docs))
		for _, doc := range docs {
			if _, err := doc.definition(); err != nil {
				if expected != nil {
					return nil, err
				}
				continue
			}
			out = append(out, doc.revision())
		}
		return out, nil
	})
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, apperr.New(apperr.NotFound, "workflow not found")
	}
	return revisions, err
}

func (r *WorkflowsRepo) WorkflowRevision(workflowID, revisionID string) (domain.DefinitionRevision, bool) {
	revision, found, err := r.workflowRevision(workflowID, revisionID, nil)
	return revision, found && err == nil
}

func (r *WorkflowsRepo) WorkflowRevisionForSnapshot(expected domain.WorkflowDefinition, revisionID string) (domain.DefinitionRevision, bool, error) {
	return r.workflowRevision(expected.ID, revisionID, &expected)
}

func (r *WorkflowsRepo) workflowRevision(workflowID, revisionID string, expected *domain.WorkflowDefinition) (domain.DefinitionRevision, bool, error) {
	if strings.TrimSpace(revisionID) == "" {
		return domain.DefinitionRevision{}, false, nil
	}
	revision, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.DefinitionRevision, error) {
		doc, wf, err := r.workflowHistoryHead(ctx, workflowID, expected)
		if err != nil {
			return domain.DefinitionRevision{}, err
		}
		filter := append(idFilter(revisionID), workflowHistoryScope(doc, wf.ProjectID)...)
		var saved workflowRevisionDoc
		if err := r.db.Collection(workflowRevisions).FindOne(ctx, filter).Decode(&saved); err != nil {
			return domain.DefinitionRevision{}, err
		}
		if _, err := saved.definition(); err != nil {
			return domain.DefinitionRevision{}, err
		}
		return saved.revision(), nil
	})
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.DefinitionRevision{}, false, nil
	}
	return revision, err == nil, err
}

func (r *WorkflowsRepo) RestoreWorkflowRevision(revisionID string) (domain.WorkflowDefinition, error) {
	return r.restoreWorkflowRevision(revisionID, nil)
}

func (r *WorkflowsRepo) RestoreWorkflowRevisionForSnapshot(expected domain.WorkflowDefinition, revisionID string) (domain.WorkflowDefinition, error) {
	return r.restoreWorkflowRevision(revisionID, &expected)
}

func (r *WorkflowsRepo) restoreWorkflowRevision(revisionID string, expected *domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	notFound := apperr.New(apperr.NotFound, "revision not found")
	if strings.TrimSpace(revisionID) == "" {
		return domain.WorkflowDefinition{}, notFound
	}
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.WorkflowDefinition, error) {
		var saved workflowRevisionDoc
		err := r.db.Collection(workflowRevisions).FindOne(ctx, idFilter(revisionID)).Decode(&saved)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return domain.WorkflowDefinition{}, notFound
		}
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if expected != nil && (expected.ID != saved.WorkflowID || expected.Generic != saved.Generic) {
			return domain.WorkflowDefinition{}, notFound
		}
		effective, err := r.resolveWorkflowDoc(ctx, saved.WorkflowID)
		if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (effective.ID.Generic != saved.Generic || effective.Generation != saved.Generation || effective.Deleted) {
			return domain.WorkflowDefinition{}, notFound
		}
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		doc, old, err := r.lockLiveWorkflow(ctx, effective.ID)
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if err := workflowstore.CheckSnapshot(expected, old); err != nil {
			return domain.WorkflowDefinition{}, err
		}
		if doc.Generation != saved.Generation || old.ProjectID != saved.ProjectID {
			return domain.WorkflowDefinition{}, notFound
		}
		next, err := saved.definition()
		if err != nil {
			return domain.WorkflowDefinition{}, err
		}
		next.Revision, next.Version = old.Revision, max(next.Version, old.Version)
		if saved.Generic {
			template, err := doc.template()
			if err != nil {
				return domain.WorkflowDefinition{}, err
			}
			return r.editGenericWorkflow(ctx, doc, old, next, template, false)
		}
		return r.editWorkflow(ctx, doc, old, next, false)
	})
}
