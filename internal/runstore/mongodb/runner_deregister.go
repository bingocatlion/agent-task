// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	revokedRunnerSweepLimit = 8
	revokedTaskSweepLimit   = 8
)

type runnerRevocation struct {
	ID             string `bson:"_id"`
	RevokedAtNS    int64  `bson:"revoked_at_ns"`
	CleanupPending bool   `bson:"cleanup_pending"`
}

// DeregisterRunner invalidates the runner before scanning pinned queued work.
// A permanent receipt prevents ID reuse and lets a sweep resume cleanup after
// a primary switch, interrupted request, or a large credential-bearing task.
func (r *RunnersRepo) DeregisterRunner(id string, now time.Time) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return runnerstore.ErrNotFound
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	revocation, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (runnerRevocation, error) {
		filter := append(idFilter(id), activeRunnerRegistryEntries())
		var current runnerRevocation
		registry := r.db.Collection(runnerRegistryEntries)
		if err := r.lockRunnerRegistry(ctx, filter, &current, "_id"); err != nil {
			if !errors.Is(err, mongo.ErrNoDocuments) {
				return runnerRevocation{}, err
			}
			err := registry.FindOne(ctx, idFilter(id)).Decode(&current)
			return current, err
		}
		current = runnerRevocation{ID: id, RevokedAtNS: now.UnixNano(), CleanupPending: true}
		// Replace the machine entirely to destroy its session token hash and
		// settings while retaining only the revoked ID and cleanup state.
		if _, err := registry.ReplaceOne(ctx, filter, current); err != nil {
			return runnerRevocation{}, err
		}
		_, err := r.db.Collection(runnerPreferences).DeleteMany(ctx, bson.D{{Key: "runner_id", Value: id}})
		return current, err
	})
	if err != nil {
		return runnerRegistryWriteError(err)
	}
	if !revocation.CleanupPending {
		return nil
	}
	return r.cleanRevokedRunnerTasks(ctx, revocation)
}

func (r *RunnersRepo) cleanRevokedRunnerTasks(ctx context.Context, entry runnerRevocation) error {
	filter := bson.D{{Key: "runner_id", Value: entry.ID}, {Key: "status", Value: domain.RunnerTaskQueued}}
	opts := options.Find().SetSort(runnerTaskOrder(1)).SetLimit(revokedTaskSweepLimit + 1).
		SetProjection(bson.D{{Key: "_id", Value: 1}})
	rows, err := r.db.Collection(runnerTasks).Find(ctx, filter, opts)
	if err != nil {
		return err
	}
	var tasks []struct {
		ID string `bson:"_id"`
	}
	if err := rows.All(ctx, &tasks); err != nil {
		return err
	}
	var cleanupError error
	for _, task := range tasks[:min(len(tasks), revokedTaskSweepLimit)] {
		scope := append(idFilter(task.ID), bson.E{Key: "runner_id", Value: entry.ID})
		if err := r.cancelRunnerTask(ctx, scope, domain.RunnerTaskQueued, time.Unix(0, entry.RevokedAtNS).UTC()); err != nil {
			cleanupError = errors.Join(cleanupError, err)
		}
	}
	if cleanupError != nil {
		return cleanupError
	}
	if len(tasks) > revokedTaskSweepLimit {
		return nil
	}
	filter = append(idFilter(entry.ID), bson.E{Key: "revoked_at_ns", Value: entry.RevokedAtNS})
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "cleanup_pending", Value: false}}}}
	_, err = r.db.Collection(runnerRegistryEntries).UpdateOne(ctx, filter, update)
	return err
}

func (r *RunnersRepo) sweepRevokedRunnerTasks() {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	if err := r.sweepPendingDeregistrations(ctx); err != nil {
		slog.Warn("MongoDB Runner deregistration cleanup failed", "error", err)
	}
}

func (r *RunnersRepo) sweepPendingDeregistrations(ctx context.Context) error {
	filter := bson.D{{Key: "cleanup_pending", Value: true}}
	opts := options.Find().SetSort(bson.D{{Key: "revoked_at_ns", Value: 1}, {Key: "_id", Value: 1}}).SetLimit(revokedRunnerSweepLimit)
	rows, err := r.db.Collection(runnerRegistryEntries).Find(ctx, filter, opts)
	if err != nil {
		return err
	}
	var entries []runnerRevocation
	if err := rows.All(ctx, &entries); err != nil {
		return err
	}
	var sweepError error
	for _, entry := range entries {
		if err := r.cleanRevokedRunnerTasks(ctx, entry); err != nil {
			sweepError = errors.Join(sweepError, err)
		}
	}
	return sweepError
}
