// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func runnerProviderList(providers []string) []string {
	allowed := make([]string, 0, len(providers))
	for _, provider := range providers {
		if provider = strings.TrimSpace(provider); provider != "" {
			allowed = append(allowed, provider)
		}
	}
	return allowed
}

func queuedRunnerFilter(runnerID string, providers []string, allowReclaimed bool) bson.D {
	var attempt any = 0
	if allowReclaimed {
		attempt = bson.D{{Key: "$gte", Value: 0}, {Key: "$lt", Value: int64(maxRunnerAttempt)}}
	}
	return bson.D{
		{Key: "status", Value: domain.RunnerTaskQueued}, {Key: "attempt", Value: attempt},
		{Key: "runner_id", Value: bson.D{{Key: "$in", Value: bson.A{"", runnerID}}}},
		{Key: "provider", Value: bson.D{{Key: "$in", Value: providers}}},
	}
}

func (r *RunnersRepo) RunnerTaskAvailable(runnerID string, providers []string, allowReclaimed bool) (bool, error) {
	runnerID = strings.TrimSpace(runnerID)
	allowed := runnerProviderList(providers)
	if runnerID == "" || len(allowed) == 0 {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	if revoked, err := r.runnerRevoked(ctx, runnerID); revoked || err != nil {
		return false, err
	}
	return r.queuedRunnerTaskAvailable(ctx, queuedRunnerFilter(runnerID, allowed, allowReclaimed))
}

func (r *RunnersRepo) queuedRunnerTaskAvailable(ctx context.Context, filter bson.D) (bool, error) {
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := r.db.Collection(runnerTasks).FindOne(ctx, filter, opts).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}

func (r *RunnersRepo) ClaimRunnerTask(runnerID string, providers []string, now time.Time, ttl time.Duration, allowReclaimed bool) (domain.RunnerTask, bool, error) {
	runnerID = strings.TrimSpace(runnerID)
	if runnerID == "" {
		return domain.RunnerTask{}, false, errors.New("runner id is required")
	}
	allowed := runnerProviderList(providers)
	if len(allowed) == 0 {
		return domain.RunnerTask{}, false, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := queuedRunnerFilter(runnerID, allowed, allowReclaimed)
	// An empty poll need not write the Runner fence. A positive read is
	// advisory: select from a fresh transaction after fencing revocation.
	if available, err := r.queuedRunnerTaskAvailable(ctx, filter); err != nil || !available {
		return domain.RunnerTask{}, false, err
	}

	// Select and update the oldest eligible header atomically on the
	// primary. Fetch the body under the same transaction.
	task, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.RunnerTask, error) {
		if revoked, err := r.lockRunnerForQueue(ctx, runnerID); revoked || err != nil {
			return domain.RunnerTask{}, err
		}
		update := bson.D{
			{Key: "$set", Value: bson.D{
				{Key: "status", Value: domain.RunnerTaskLeased}, {Key: "lease_owner", Value: runnerID},
				{Key: "lease_until_ns", Value: now.Add(ttl).UnixNano()}, {Key: "desired_state", Value: ""},
				{Key: "updated_at_ns", Value: now.UnixNano()},
			}},
			{Key: "$inc", Value: bson.D{{Key: "attempt", Value: 1}}},
		}
		opts := options.FindOneAndUpdate().SetSort(runnerTaskOrder(1)).SetReturnDocument(options.After)
		var doc runnerTaskDoc
		err := r.db.Collection(runnerTasks).FindOneAndUpdate(ctx, filter, update, opts).Decode(&doc)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return domain.RunnerTask{}, nil
		}
		if err != nil {
			return domain.RunnerTask{}, err
		}
		return r.readRunnerTask(ctx, doc)
	})
	return task, task.ID != "" && err == nil, err
}

func (r *RunnersRepo) StartRunnerTask(id, runnerID string, attempt int, now time.Time) error {
	_, err := withRunnerTaskLease(r, id, runnerID, attempt, now, func(ctx context.Context, doc runnerTaskDoc, _ *runnerTaskPayloadWrite) (struct{}, error) {
		fields := bson.D{{Key: "status", Value: domain.RunnerTaskRunning}, {Key: "updated_at_ns", Value: now.UnixNano()}}
		if doc.StartedAtNS == nil {
			fields = append(fields, bson.E{Key: "started_at_ns", Value: now.UnixNano()})
		}
		return struct{}{}, r.updateRunnerTask(ctx, id, fields)
	})
	return err
}

func (r *RunnersRepo) RenewRunnerTaskLease(id, runnerID string, attempt int, ttl time.Duration, now time.Time) (string, error) {
	return withRunnerTaskLease(r, id, runnerID, attempt, now, func(ctx context.Context, doc runnerTaskDoc, _ *runnerTaskPayloadWrite) (string, error) {
		fields := bson.D{
			{Key: "lease_until_ns", Value: now.Add(ttl).UnixNano()}, {Key: "updated_at_ns", Value: now.UnixNano()},
		}
		return doc.DesiredState, r.updateRunnerTask(ctx, id, fields)
	})
}

func (r *RunnersRepo) CompleteRunnerTask(id, runnerID string, attempt int, status string, exitCode *int, result, errMsg string,
	artifacts map[string]string, outputs *domain.RunnerTaskOutputs, now time.Time,
) error {
	if !terminalRunnerTask(status) {
		return fmt.Errorf("invalid final task status %q", status)
	}
	_, err := withRunnerTaskLease(r, id, runnerID, attempt, now, func(ctx context.Context, doc runnerTaskDoc, write *runnerTaskPayloadWrite) (struct{}, error) {
		task, err := r.readRunnerTask(ctx, doc)
		if err != nil {
			return struct{}{}, err
		}
		task.Status, task.ExitCode, task.Result, task.Error = status, exitCode, result, errMsg
		if artifacts != nil {
			task.Artifacts = artifacts
		}
		if outputs != nil {
			task.Outputs = outputs
		}
		runnertaskstore.Finish(&task, now)
		return struct{}{}, write.replace(ctx, doc, task)
	})
	return err
}

func withRunnerTaskLease[T any](r *RunnersRepo, id, runnerID string, attempt int, now time.Time,
	apply func(context.Context, runnerTaskDoc, *runnerTaskPayloadWrite) (T, error),
) (T, error) {
	var zero T
	if id == "" || strings.TrimSpace(runnerID) == "" || attempt < 1 || int64(attempt) > maxRunnerAttempt {
		return zero, runnertaskstore.ErrLeaseLost
	}
	start := time.Now()
	current := func() time.Time { return now.Add(time.Since(start)) }
	return runnerTaskTransaction(context.Background(), r, func(ctx context.Context, write *runnerTaskPayloadWrite) (T, error) {
		filter := append(idFilter(id),
			bson.E{Key: "lease_owner", Value: runnerID}, bson.E{Key: "attempt", Value: attempt},
			bson.E{Key: "status", Value: bson.D{{Key: "$in", Value: bson.A{domain.RunnerTaskLeased, domain.RunnerTaskRunning}}}},
			bson.E{Key: "lease_until_ns", Value: bson.D{{Key: "$gt", Value: current().UnixNano()}}},
		)
		doc, err := r.lockRunnerTask(ctx, filter)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return zero, runnertaskstore.ErrLeaseLost
		}
		if err != nil {
			return zero, err
		}
		// The supplied clock may represent synthetic time. Account for real
		// queuing and retry delays using monotonic elapsed time once locked.
		if !doc.summary().HasLiveLease(runnerID, attempt, current()) {
			return zero, runnertaskstore.ErrLeaseLost
		}
		value, err := apply(ctx, doc, write)
		if err != nil {
			return zero, err
		}
		// Keep the original claim valid through mutation, before handoff is
		// allowed to acquire the same document after commit.
		if !doc.summary().HasLiveLease(runnerID, attempt, current()) {
			return zero, runnertaskstore.ErrLeaseLost
		}
		return value, nil
	})
}
