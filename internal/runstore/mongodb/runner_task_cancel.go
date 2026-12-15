// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (r *RunnersRepo) CancelRunnerTask(id string, now time.Time) error {
	return r.cancelRunnerTask(context.Background(), idFilter(id), activeRunnerTaskStatus(), now)
}

func (r *RunnersRepo) cancelRunnerTask(ctx context.Context, scope bson.D, status any, now time.Time) error {
	_, err := runnerTaskTransaction(ctx, r, func(ctx context.Context, write *runnerTaskPayloadWrite) (struct{}, error) {
		filter := append(scope, bson.E{Key: "status", Value: status})
		doc, err := r.lockRunnerTask(ctx, filter)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, nil
		}
		if err != nil {
			return struct{}{}, err
		}
		if doc.Status != domain.RunnerTaskQueued {
			fields := bson.D{{Key: "desired_state", Value: domain.RunnerTaskDesiredCancel}, {Key: "updated_at_ns", Value: now.UnixNano()}}
			return struct{}{}, r.updateRunnerTask(ctx, doc.ID, fields)
		}
		task, err := r.readRunnerTask(ctx, doc)
		if err != nil {
			return struct{}{}, err
		}
		task.Status, task.DesiredState = domain.RunnerTaskCanceled, ""
		runnertaskstore.Finish(&task, now)
		return struct{}{}, write.replace(ctx, doc, task)
	})
	return err
}

func (r *RunnersRepo) CancelRunnerTasksForRun(runID string, now time.Time) ([]string, error) {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return []string{}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	docs, err := r.activeRunnerTaskDocs(ctx, runID)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(docs))
	for _, doc := range docs {
		scope := append(idFilter(doc.ID), bson.E{Key: "run_id", Value: runID})
		if err := r.cancelRunnerTask(context.Background(), scope, activeRunnerTaskStatus(), now); err != nil {
			return ids, err
		}
		ids = append(ids, doc.ID)
	}
	return ids, nil
}

func expiredRunnerTaskFilter(now time.Time) bson.D {
	return bson.D{
		{Key: "status", Value: bson.D{{Key: "$in", Value: bson.A{domain.RunnerTaskLeased, domain.RunnerTaskRunning}}}},
		{Key: "lease_until_ns", Value: bson.D{{Key: "$lt", Value: now.UnixNano()}}},
	}
}

// ExpireRunnerTasks walks indexed candidate IDs, then rechecks each deadline
// under its own task write lock. This keeps a large recovery sweep from
// holding a single transaction open across many task payloads.
func (r *RunnersRepo) ExpireRunnerTasks(now time.Time) ([]domain.RunnerTask, error) {
	defer r.sweepAbandonedRunnerPayloads()
	defer r.sweepRevokedRunnerTasks()
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := expiredRunnerTaskFilter(now)
	opts := options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}, {Key: "runner_id", Value: 1}}).
		SetSort(bson.D{{Key: "lease_until_ns", Value: 1}, {Key: "_id", Value: 1}})
	rows, err := r.db.Collection(runnerTasks).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	var candidates []struct {
		ID       string `bson:"_id"`
		RunnerID string `bson:"runner_id"`
	}
	if err := rows.All(ctx, &candidates); err != nil {
		return nil, err
	}
	var recovered []domain.RunnerTask
	for _, candidate := range candidates {
		task, err := r.expireRunnerTask(candidate.ID, candidate.RunnerID, now)
		if err != nil {
			return recovered, err
		}
		if task.ID != "" {
			recovered = append(recovered, task)
		}
	}
	return recovered, nil
}

func (r *RunnersRepo) sweepAbandonedRunnerPayloads() {
	ctx, cancel := context.WithTimeout(context.Background(), runnerPayloadCleanupTimeout)
	defer cancel()
	if err := r.sweepRunnerTaskPayloads(ctx, time.Now()); err != nil {
		slog.Warn("MongoDB Runner task payload cleanup failed", "error", err)
	}
}

func (r *RunnersRepo) expireRunnerTask(id, pinnedRunnerID string, now time.Time) (domain.RunnerTask, error) {
	return runnerTaskTransaction(context.Background(), r, func(ctx context.Context, write *runnerTaskPayloadWrite) (domain.RunnerTask, error) {
		revoked, err := r.lockRunnerForQueue(ctx, pinnedRunnerID)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		filter := append(idFilter(id), bson.E{Key: "runner_id", Value: pinnedRunnerID})
		filter = append(filter, expiredRunnerTaskFilter(now)...)
		doc, err := r.lockRunnerTask(ctx, filter)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return domain.RunnerTask{}, nil
		}
		if err != nil {
			return domain.RunnerTask{}, err
		}
		task, err := r.readRunnerTask(ctx, doc)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		runnertaskstore.Expire(&task, now)
		if revoked && task.Status == domain.RunnerTaskQueued {
			// An unacknowledged operation may have executed remotely, but
			// a task pinned to this revoked identity cannot be retried.
			task.Status, task.Error = domain.RunnerTaskFailed, runnertaskstore.LeaseExpiredFailure
			runnertaskstore.Finish(&task, now)
		}
		if task.Status == domain.RunnerTaskFailed {
			return task, write.replace(ctx, doc, task)
		}
		fields := bson.D{
			{Key: "status", Value: task.Status}, {Key: "desired_state", Value: ""},
			{Key: "lease_owner", Value: ""}, {Key: "lease_until_ns", Value: nil},
			{Key: "updated_at_ns", Value: now.UnixNano()}, {Key: "lease_expired", Value: false},
		}
		return task, r.updateRunnerTask(ctx, id, fields)
	})
}
