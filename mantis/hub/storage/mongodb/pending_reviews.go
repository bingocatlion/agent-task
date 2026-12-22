// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

func (s *Store) PendingReviews(ctx context.Context, in storage.PendingTaskReviewQuery) ([]storage.PendingTaskReview, error) {
	if !validProjectKey(in.ProjectKey) || !in.ValidPage() {
		return nil, fault("VALIDATION", "Supply a valid project and pending review page.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.PendingTaskReview, error) {
		actor, project, err := s.readAuthorizedProject(ctx, in.ProjectKey, in.Credential)
		if err != nil {
			return nil, err
		}
		if actor.ID != in.Principal {
			return nil, fault("UNAUTHORIZED", "The credential no longer identifies this reviewer.")
		}
		if !actor.Owner && !actor.Reviewer {
			return nil, nil
		}
		if !actor.Owner {
			if _, err := s.workerCredentialDeadline(ctx, project, in.Credential); err != nil {
				return nil, err
			}
		}
		filter := append(projectTaskFilter(project.ID),
			bson.E{Key: "_id.task", Value: bson.D{{Key: "$gt", Value: in.AfterTask}}},
			bson.E{Key: "value.status", Value: "review"},
			bson.E{Key: "value.revision", Value: bson.D{{Key: "$gt", Value: 0}}},
			bson.E{Key: "value.version", Value: bson.D{{Key: "$lt", Value: int64(math.MaxInt64)}}},
			bson.E{Key: "submission.agent", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$nin", Value: bson.A{"", actor.ID}}}},
			bson.E{Key: "$expr", Value: bson.D{{Key: "$eq", Value: bson.A{"$submission.revision", "$value.revision"}}}})
		query := options.Find().SetSort(bson.D{{Key: "_id.task", Value: 1}}).SetLimit(int64(in.PageSize + 1)).
			SetProjection(bson.D{{Key: "_id", Value: 1}, {Key: "value.id", Value: 1}, {Key: "value.project", Value: 1},
				{Key: "value.title", Value: 1}, {Key: "value.revision", Value: 1}})
		docs, err := findRuntimeRows[taskDocument](ctx, s.db.Collection(taskCollection), filter, query)
		if err != nil {
			return nil, err
		}
		out := make([]storage.PendingTaskReview, 0, len(docs))
		for _, doc := range docs {
			if doc.ID.Scope != project.ID || doc.Value.Project != in.Project || doc.ID.Task != doc.Value.ID {
				return nil, errors.New("MongoDB pending review has invalid task coordinates")
			}
			out = append(out, storage.PendingTaskReview{Project: in.Project, TaskID: doc.ID.Task, Title: doc.Value.Title, Revision: doc.Value.Revision})
		}
		return out, nil
	})
}
