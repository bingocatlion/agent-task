// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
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
	expired := make([]taskDocument, 0, len(tasks))
	events := make([]eventDocument, 0, len(tasks))
	for _, task := range tasks {
		if task.Runner != nil {
			continue
		}
		task, event, err := prepareExpiredTaskLease(project, task, batch)
		if err != nil {
			return err
		}
		expired = append(expired, task)
		events = append(events, event)
	}
	if len(expired) == 0 {
		return nil
	}
	return s.writeExpiredTaskLeases(ctx, project.ID, expired, events)
}

// prepareExpiredTaskLease retains the checkpoint and blocks tasks after the retry limit.
func prepareExpiredTaskLease(project *projectState, task taskDocument, batch *expiryBatch) (taskDocument, eventDocument, error) {
	row := &task.Value
	if row.Version == math.MaxInt64 {
		return taskDocument{}, eventDocument{}, errors.New("MongoDB task version is exhausted")
	}
	status, body := "todo", "Lease expired; the task is available for recovery."
	if row.Attempt >= storage.MaxTaskAttempts {
		status, body = "blocked", "Lease expired; retry limit reached."
	}
	row.Status, row.Holder, row.LeaseUntil = status, "", nil
	row.Version++
	task.ClaimDigest = ""
	task.Recovery = nil
	event, err := nextLeaseEvent(project, row.ID, "system", "lease_expired", status, batch)
	if err != nil {
		return taskDocument{}, eventDocument{}, err
	}
	row.Notes = append(row.Notes, storage.RuntimeNote{ID: project.EventCursor, Author: "system", Kind: "lease_expired",
		Body: body, Created: project.LeaseClock})
	return task, event, nil
}

// Both collection batches run inside the transaction that holds the project fence.
func (s *Store) writeExpiredTaskLeases(ctx context.Context, id projectID, tasks []taskDocument, events []eventDocument) error {
	count := int64(len(tasks))
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "event_cursor", Value: count}}}}
	if len(tasks) == 1 && events[0].ExpiryBatch == "" && s.canBulkWriteProjectEvent(ctx) {
		if err := s.writeCombinedProjectEvent(ctx, id, update, events[0]); err != nil {
			return err
		}
		return s.writeLeaseTask(ctx, tasks[0])
	}
	advanced, err := s.db.Collection(projectCollection).UpdateByID(ctx, id, update)
	if err != nil {
		return err
	}
	if advanced.MatchedCount != 1 {
		return errors.New("MongoDB lease expiry lost its project")
	}
	if _, err := s.db.Collection(eventCollection).InsertMany(ctx, events); err != nil {
		return err
	}
	if len(tasks) == 1 {
		return s.writeLeaseTask(ctx, tasks[0])
	}
	writes := make([]mongo.WriteModel, 0, len(tasks))
	for _, task := range tasks {
		writes = append(writes, mongo.NewUpdateOneModel().SetFilter(bson.D{{Key: "_id", Value: task.ID}}).SetUpdate(leaseTaskUpdate(task)))
	}
	result, err := s.db.Collection(taskCollection).BulkWrite(ctx, writes)
	if err == nil && result.MatchedCount != count {
		return errors.New("MongoDB lease expiry targets changed inside the fenced batch")
	}
	return err
}
