// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

// ListRuntimePlanImports reads a bounded page of the Owner's draft and publication metadata.
func (s *Store) ListRuntimePlanImports(ctx context.Context, key storage.ProjectKey, credential, change string) ([]storage.PlanImportHistoryEntry, error) {
	if !validProjectKey(key) || !identifier.MatchString(change) {
		return nil, fault("VALIDATION", "Supply a valid project and change.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.PlanImportHistoryEntry, error) {
		actor, project, err := s.readAuthorizedProject(ctx, key, credential)
		if err != nil {
			return nil, err
		}
		if !actor.Owner {
			return nil, fault("FORBIDDEN", "Owner access is required.")
		}
		id := planID{Scope: project.ID, Change: change}
		filter := append(projectTaskFilter(project.ID), bson.E{Key: "_id.change", Value: change})
		query := options.Find().SetLimit(100).SetSort(bson.D{{Key: "created_at", Value: -1}, {Key: knowledgeCreatedSubmillisField, Value: -1}, {Key: "_id.reference", Value: -1}}).
			SetProjection(bson.D{{Key: "manifest", Value: 0}})
		rows, err := findRuntimeRows[planPreviewDocument](ctx, s.db.Collection(planPreviewCollection), filter, query)
		if err != nil {
			return nil, err
		}
		history := make([]storage.PlanImportHistoryEntry, 0, len(rows))
		for _, row := range rows {
			if row.ID.Plan != id || !validPlanPreviewMetadata(row) {
				return nil, errors.New("MongoDB OpenSpec history contains invalid preview metadata")
			}
			history = append(history, storage.PlanImportHistoryEntry{ImportID: row.ID.Reference, ManifestSHA256: row.Digest,
				ExpectedPlanVersion: row.ExpectedVersion, PublishedVersion: row.PublishedVersion, RepositoryID: row.RepositoryID,
				SourceCommit: row.SourceCommit, CreatedAt: row.Created.UTC()})
		}
		return history, nil
	})
}
