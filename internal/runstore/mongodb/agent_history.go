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

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	agentRevisionEntries = "execution_agent_revisions"
	agentHistoryPageSize = 20
)

type agentRevisionDoc struct {
	ID          string `bson:"_id"`
	AgentID     string `bson:"agent_id"`
	ProjectID   string `bson:"project_id"`
	Generation  int64  `bson:"generation"`
	Version     int    `bson:"version"`
	Revision    int    `bson:"revision"`
	Name        string `bson:"name"`
	Payload     []byte `bson:"payload"`
	CreatedAtNS int64  `bson:"created_at_ns"`
}

func (doc agentRevisionDoc) definition() (domain.AgentDefinition, error) {
	var agent domain.AgentDefinition
	if err := json.Unmarshal(doc.Payload, &agent); err != nil || agent.ID != doc.AgentID || agent.Version != doc.Version ||
		agent.ProjectID != doc.ProjectID {
		return domain.AgentDefinition{}, errors.New("invalid MongoDB agent revision")
	}
	return agent, nil
}

func (doc agentRevisionDoc) revision() domain.DefinitionRevision {
	return domain.DefinitionRevision{
		ID: doc.ID, Kind: "agent", EntityID: doc.AgentID, Name: doc.Name, Version: doc.Version, Revision: doc.Revision,
		Summary: fmt.Sprintf("%s v%d #%d", doc.Name, doc.Version, doc.Revision), Payload: doc.Payload,
		CreatedAt: time.Unix(0, doc.CreatedAtNS).UTC(),
	}
}

func (r *AssetsRepo) snapshotAgentRevision(ctx context.Context, doc roleCatalogDoc, old domain.AgentDefinition, now time.Time) error {
	payload, err := json.Marshal(old)
	if err != nil {
		return err
	}
	_, err = r.db.Collection(agentRevisionEntries).InsertOne(ctx, agentRevisionDoc{
		ID: bson.NewObjectID().Hex(), AgentID: doc.ID, ProjectID: old.ProjectID, Generation: doc.Generation,
		Version: old.Version, Name: old.Name, Payload: payload, CreatedAtNS: now.UnixNano(),
	})
	return err
}

func agentRevisionScope(doc roleCatalogDoc, projectID string) bson.D {
	return bson.D{{Key: "agent_id", Value: doc.ID}, {Key: "project_id", Value: projectID}, {Key: "generation", Value: doc.Generation}}
}

func (r *AssetsRepo) AgentRevisions(id string) []domain.DefinitionRevision {
	revisions, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) ([]domain.DefinitionRevision, error) {
		doc, err := r.readRole(ctx, id)
		if err != nil {
			return nil, err
		}
		agent, err := doc.definition()
		if err != nil {
			return nil, err
		}
		opts := options.Find().SetSort(bson.D{{Key: "created_at_ns", Value: -1}, {Key: "_id", Value: -1}}).SetLimit(agentHistoryPageSize)
		rows, err := r.db.Collection(agentRevisionEntries).Find(ctx, agentRevisionScope(doc, agent.ProjectID), opts)
		if err != nil {
			return nil, err
		}
		var docs []agentRevisionDoc
		if err := rows.All(ctx, &docs); err != nil {
			return nil, err
		}
		out := make([]domain.DefinitionRevision, 0, len(docs))
		for _, rev := range docs {
			if _, err := rev.definition(); err == nil {
				out = append(out, rev.revision())
			}
		}
		return out, nil
	})
	if err != nil {
		return []domain.DefinitionRevision{}
	}
	return revisions
}

func (r *AssetsRepo) AgentRevision(id, revisionID string) (domain.DefinitionRevision, bool) {
	if strings.TrimSpace(revisionID) == "" {
		return domain.DefinitionRevision{}, false
	}
	revision, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.DefinitionRevision, error) {
		doc, err := r.readRole(ctx, id)
		if err != nil {
			return domain.DefinitionRevision{}, err
		}
		agent, err := doc.definition()
		if err != nil {
			return domain.DefinitionRevision{}, err
		}
		filter := append(idFilter(revisionID), agentRevisionScope(doc, agent.ProjectID)...)
		var rev agentRevisionDoc
		if err := r.db.Collection(agentRevisionEntries).FindOne(ctx, filter).Decode(&rev); err != nil {
			return domain.DefinitionRevision{}, err
		}
		if _, err := rev.definition(); err != nil {
			return domain.DefinitionRevision{}, err
		}
		return rev.revision(), nil
	})
	return revision, err == nil
}

func (r *AssetsRepo) RestoreAgentRevision(id string) (domain.AgentDefinition, error) {
	notFound := apperr.New(apperr.NotFound, "revision not found")
	if strings.TrimSpace(id) == "" {
		return domain.AgentDefinition{}, notFound
	}
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.AgentDefinition, error) {
		var rev agentRevisionDoc
		err := r.db.Collection(agentRevisionEntries).FindOne(ctx, idFilter(id)).Decode(&rev)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return domain.AgentDefinition{}, notFound
		}
		if err != nil {
			return domain.AgentDefinition{}, err
		}
		doc, err := lockCatalogDoc[roleCatalogDoc](ctx, r.db.Collection(roleCatalogEntries), rev.AgentID)
		if errors.Is(err, mongo.ErrNoDocuments) || doc.Deleted || err == nil && doc.Generation != rev.Generation {
			return domain.AgentDefinition{}, notFound
		}
		if err != nil {
			return domain.AgentDefinition{}, err
		}
		old, err := doc.definition()
		if err != nil {
			return domain.AgentDefinition{}, err
		}
		if old.ProjectID != rev.ProjectID {
			return domain.AgentDefinition{}, notFound
		}
		restored, err := rev.definition()
		if err != nil {
			return domain.AgentDefinition{}, err
		}
		restored.Version = old.Version + 1
		return r.writeRole(ctx, doc, old, restored, true, restored.Shared)
	})
}
