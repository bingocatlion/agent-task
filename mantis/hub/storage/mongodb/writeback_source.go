// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/repoidentity"
)

type planBinding struct {
	RepositoryID string `bson:"repository_id,omitempty"`
	SourceSHA256 string `bson:"source_sha256,omitempty"`
}

func (s *Store) readWritebackSource(ctx context.Context, key planID) (*storage.TaskPlanSource, bool, error) {
	var plan planBinding
	err := s.db.Collection(planCollection).FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Decode(&plan)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if plan.RepositoryID == "" && plan.SourceSHA256 == "" {
		return nil, true, nil
	}
	if !identifier.MatchString(plan.RepositoryID) || !storage.ValidSHA256(plan.SourceSHA256) {
		return nil, false, errors.New("MongoDB checklist plan has invalid source metadata")
	}
	repo, err := s.readRepositoryBinding(ctx, repositoryID{Scope: key.Scope, Repo: plan.RepositoryID})
	if err != nil {
		return nil, false, err
	}
	return &storage.TaskPlanSource{RepositoryID: repo.ID.Repo, Remote: repo.Remote, SourceSHA256: plan.SourceSHA256,
		Path: repoidentity.ChecklistPath(repo.OpenSpecRoot, key.Change)}, true, nil
}

func checkWritebackSource(in storage.TaskWritebackReport, source *storage.TaskPlanSource) error {
	if (source == nil && (in.RepositoryID != "" || in.Path != "")) ||
		(source != nil && (in.RepositoryID != source.RepositoryID || in.Path != source.Path)) {
		return fault("CONFLICT", "The writeback report must match the change's repository and checklist path.")
	}
	for _, item := range in.Tasks {
		if (source == nil && item.Source != nil) || (source != nil && (item.Source == nil || *item.Source != *source)) {
			return fault("CONFLICT", "The checklist source changed after the pending tasks were read.")
		}
	}
	return nil
}
