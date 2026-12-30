// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var _ runnerstore.TeamAccess = (*RunnersRepo)(nil)
var _ runnerstore.DispatchTargetReader = (*RunnersRepo)(nil)

func runnerProjectProjection() bson.D {
	return append(projectMembershipProjection(), bson.E{Key: "archived_at_ns", Value: 1})
}

func runnerProject(doc projectDoc) domain.Project {
	project := doc.membership()
	project.ArchivedAt = timeFromUnixNS(doc.ArchivedAtNS)
	return project
}

func (r *RunnersRepo) readRunnerProject(ctx context.Context, projectID string) (domain.Project, error) {
	if projectID == "" {
		return domain.Project{}, nil
	}
	var doc projectDoc
	opts := options.FindOne().SetProjection(runnerProjectProjection())
	err := r.db.Collection(projectEntries).FindOne(ctx, idFilter(projectID), opts).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Project{}, nil
	}
	return runnerProject(doc), err
}

func (r *RunnersRepo) ProjectWritableBy(projectID string, userID int64) bool {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	project, err := r.readRunnerProject(ctx, projectID)
	return err == nil && runnerstore.WritableProject(project, projectID, userID)
}

func (r *RunnersRepo) listRunners(ctx context.Context, filter bson.D) ([]domain.Runner, error) {
	filter = append(filter, activeRunnerRegistryEntries())
	opts := options.Find().SetSort(bson.D{{Key: "created_at_ns", Value: 1}, {Key: "_id", Value: 1}})
	rows, err := r.db.Collection(runnerRegistryEntries).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	var docs []runnerRegistryDoc
	if err := rows.All(ctx, &docs); err != nil {
		return nil, err
	}
	out := make([]domain.Runner, 0, len(docs))
	for _, doc := range docs {
		out = append(out, doc.runner())
	}
	return out, nil
}

func (r *RunnersRepo) Runners() []domain.Runner {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	items, err := r.listRunners(ctx, nil)
	if err != nil {
		return []domain.Runner{}
	}
	return items
}

func (r *RunnersRepo) RunnersForUser(userID int64, projectID string) []runnerstore.RunnerProjectView {
	if userID <= 0 {
		return []runnerstore.RunnerProjectView{}
	}
	views, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) ([]runnerstore.RunnerProjectView, error) {
		project, err := r.readRunnerProject(ctx, projectID)
		if err != nil {
			return nil, err
		}
		writable := runnerstore.WritableProject(project, projectID, userID)
		filter := bson.D{{Key: "owner_user_id", Value: userID}}
		if writable {
			filter = bson.D{{Key: "$or", Value: bson.A{filter, bson.D{{Key: "shared_project_ids", Value: projectID}}}}}
		}
		items, err := r.listRunners(ctx, filter)
		if err != nil {
			return nil, err
		}
		out := make([]runnerstore.RunnerProjectView, 0, len(items))
		for _, runner := range items {
			owned := runner.OwnerUserID == userID
			shared := writable && runnerstore.SharedByWritableOwner(runner, project)
			if owned || shared {
				out = append(out, runnerstore.RunnerProjectView{
					Runner: runner, CanUseInProject: shared, SupportsConversation: runner.SupportsConversationCLI(),
					CanUseInConversation: runnerstore.CanUseInConversation(projectID, owned, shared, writable),
				})
			}
		}
		return out, nil
	})
	if err != nil {
		return []runnerstore.RunnerProjectView{}
	}
	return views
}

func (r *RunnersRepo) CanUseRunner(runner domain.Runner, projectID string, userID int64) bool {
	_, allowed := r.currentRunnerUse(context.Background(), runner.ID, projectID, userID, false)
	return allowed
}

func (r *RunnersRepo) CanUseConversationRunner(runner domain.Runner, projectID string, userID int64) bool {
	_, allowed := r.currentRunnerUse(context.Background(), runner.ID, projectID, userID, true)
	return allowed
}

func (r *RunnersRepo) RunnerForDispatch(ctx context.Context, id, projectID string, userID int64) (domain.Runner, bool) {
	if projectID == "" {
		return domain.Runner{}, false
	}
	if r.dispatchSnapshotRead {
		if id == "" || userID <= 0 {
			return domain.Runner{}, false
		}
		runner, err := readExecutionSnapshot(ctx, r.db.Client(), func(ctx context.Context) (domain.Runner, error) {
			return r.readDispatchTarget(ctx, id, projectID, userID)
		})
		return runner, err == nil && runner.ID != ""
	}
	return r.currentRunnerUse(ctx, id, projectID, userID, false)
}

func (r *RunnersRepo) readDispatchTarget(ctx context.Context, id, projectID string, userID int64) (domain.Runner, error) {
	// Both sides look up a single _id. The literal preserves project IDs
	// beginning with a dollar sign.
	filter := append(idFilter(strings.TrimSpace(id)), activeRunnerRegistryEntries())
	cursor, err := r.db.Collection(runnerRegistryEntries).Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: filter}},
		{{Key: "$addFields", Value: bson.D{{Key: "dispatch_project", Value: bson.D{{Key: "$literal", Value: projectID}}}}}},
		{{Key: "$lookup", Value: bson.D{
			{Key: "from", Value: projectEntries},
			{Key: "localField", Value: "dispatch_project"},
			{Key: "foreignField", Value: "_id"},
			{Key: "pipeline", Value: mongo.Pipeline{
				{{Key: "$project", Value: runnerProjectProjection()}},
			}},
			{Key: "as", Value: "project"},
		}}},
	})
	if err != nil {
		return domain.Runner{}, err
	}
	var result []struct {
		Runner  runnerRegistryDoc `bson:",inline"`
		Project []projectDoc      `bson:"project"`
	}
	if err := cursor.All(ctx, &result); err != nil {
		return domain.Runner{}, err
	}
	if len(result) != 1 || len(result[0].Project) != 1 {
		return domain.Runner{}, nil
	}
	runner := result[0].Runner.runner()
	project := runnerProject(result[0].Project[0])
	if !currentRunnerUseAllowed(runner, project, projectID, userID, false) {
		return domain.Runner{}, nil
	}
	return runner, nil
}

func (r *RunnersRepo) currentRunnerUse(ctx context.Context, id, projectID string, userID int64, conversation bool) (domain.Runner, bool) {
	if id == "" || userID <= 0 {
		return domain.Runner{}, false
	}
	runner, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Runner, error) {
		runner, err := r.findActiveRunner(ctx, id)
		if err != nil {
			return domain.Runner{}, err
		}
		project, err := r.readRunnerProject(ctx, projectID)
		if err != nil || !currentRunnerUseAllowed(runner, project, projectID, userID, conversation) {
			return domain.Runner{}, err
		}
		return runner, nil
	})
	return runner, err == nil && runner.ID != ""
}

func currentRunnerUseAllowed(runner domain.Runner, project domain.Project, projectID string, userID int64, conversation bool) bool {
	writable := runnerstore.WritableProject(project, projectID, userID)
	shared := writable && runnerstore.SharedByWritableOwner(runner, project)
	owned := userID > 0 && runner.OwnerUserID == userID
	if conversation {
		return runnerstore.CanUseInConversation(projectID, owned, shared, writable)
	}
	if projectID == "" {
		return owned
	}
	return shared
}
