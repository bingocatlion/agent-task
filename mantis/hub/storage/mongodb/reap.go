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

// Reap releases at most limit expired leases for the trusted Hub recovery worker.
func (s *Store) Reap(ctx context.Context, key storage.ProjectKey, limit int) (int, error) {
	if !identifier.MatchString(key.Tenant) || !identifier.MatchString(key.Project) || limit < 1 || limit > maxReapBatch {
		return 0, fault("VALIDATION", "Recovery requires a valid project and a batch size between 1 and 64.")
	}
	count, err := runExpiryBatch(ctx, s, keyForProject(key), "lease_expired", func(ctx context.Context, batch *expiryBatch) (int64, error) {
		project, err := s.fenceLeaseProject(ctx, key)
		if err != nil {
			return 0, err
		}
		start := project.EventCursor
		if err := s.reapLeases(ctx, &project, "", limit, batch); err != nil {
			return 0, err
		}
		return project.EventCursor - start, nil
	})
	return int(count), err
}

// reapLeases processes a bounded deadline-ordered batch under the existing project fence.
func (s *Store) reapLeases(ctx context.Context, project *projectState, task string, limit int, batch *expiryBatch) error {
	filter := append(projectTaskFilter(project.ID), bson.E{Key: "value.status", Value: "doing"}, unoccupiedRunnerTask(),
		bson.E{Key: "value.leaseuntil", Value: bson.D{{Key: "$lte", Value: project.LeaseClock}}})
	if task != "" {
		filter = append(filter, bson.E{Key: "_id.task", Value: task})
	}
	cursor, err := s.db.Collection(taskCollection).Find(ctx, filter, options.Find().SetLimit(int64(limit)).
		SetSort(bson.D{{Key: "value.leaseuntil", Value: 1}, {Key: "_id.task", Value: 1}}))
	if err != nil {
		return err
	}
	var tasks []taskDocument
	if err := cursor.All(ctx, &tasks); err != nil {
		return err
	}
	for _, task := range tasks {
		if task.Runner != nil {
			continue
		}
		if err := s.expireTaskLease(ctx, project, task, batch); err != nil {
			return err
		}
	}
	return nil
}

// expireTaskLease retains the checkpoint and blocks tasks after the retry limit.
func (s *Store) expireTaskLease(ctx context.Context, project *projectState, task taskDocument, batch *expiryBatch) error {
	row := &task.Value
	if row.Version == math.MaxInt64 {
		return errors.New("MongoDB task version is exhausted")
	}
	status, body := "todo", "Lease expired; the task is available for recovery."
	if row.Attempt >= storage.MaxTaskAttempts {
		status, body = "blocked", "Lease expired; retry limit reached."
	}
	row.Status, row.Holder, row.LeaseUntil = status, "", nil
	row.Version++
	task.ClaimDigest = ""
	task.Recovery = nil
	if err := s.appendLeaseEventWithExpiryBatch(ctx, project, row.ID, "system", "lease_expired", status, batch); err != nil {
		return err
	}
	row.Notes = append(row.Notes, storage.RuntimeNote{ID: project.EventCursor, Author: "system", Kind: "lease_expired",
		Body: body, Created: project.LeaseClock})
	return s.writeLeaseTask(ctx, task)
}
