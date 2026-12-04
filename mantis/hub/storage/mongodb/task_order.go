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

// ReorderRuntimeTask moves an inspected task relative to another inspected task in its queue.
func (s *Store) ReorderRuntimeTask(ctx context.Context, in storage.RuntimeTaskReorder) (storage.RuntimeTask, error) {
	if in.RequestID == "" || !identifier.MatchString(in.AnchorID) || in.AnchorID == in.TaskID ||
		in.ExpectedAnchorVersion <= 0 || (in.Side != "before" && in.Side != "after") {
		return storage.RuntimeTask{}, fault("VALIDATION", "A request ID, another task with its current version, and a side are required.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return s.editRuntimeTask(ctx, in.RuntimeTaskEdit, "reorder-task", false,
		func(ctx context.Context, actor storage.RuntimeActor, project *projectState, task *taskDocument) error {
			anchor, err := s.readClaimTask(ctx, project.ID, in.AnchorID)
			if err != nil {
				return err
			}
			if err := checkTaskForEdit(anchor.Value, actor, in.ExpectedAnchorVersion); err != nil {
				return err
			}
			a, b := task.Value, anchor.Value
			if a.Change != b.Change || a.Status != b.Status || a.Priority != b.Priority ||
				(a.Attempt > 0) != (b.Attempt > 0) || a.HumanOnly != b.HumanOnly {
				return fault("CONFLICT", "Reorder tasks in the same plan, status, priority, attempt group and assignment mode.")
			}
			changed, err := s.reorderRuntimeTaskGroup(ctx, in, task)
			if err != nil || !changed {
				return err
			}
			return s.appendLeaseEvent(ctx, project, task.ID.Task, actor.ID, "task_reordered", task.Value.Status)
		})
}

func (s *Store) reorderRuntimeTaskGroup(ctx context.Context, in storage.RuntimeTaskReorder, target *taskDocument) (bool, error) {
	row := target.Value
	filter := append(projectTaskFilter(target.ID.Scope), bson.E{Key: "value.change", Value: row.Change},
		bson.E{Key: "value.status", Value: row.Status}, bson.E{Key: "value.priority", Value: row.Priority},
		bson.E{Key: "value.humanonly", Value: row.HumanOnly})
	attempt := bson.E{Key: "value.attempt", Value: 0}
	if row.Attempt > 0 {
		attempt.Value = bson.D{{Key: "$gt", Value: 0}}
	}
	query := options.Find().
		SetSort(bson.D{{Key: "position", Value: 1}, {Key: "ordinal", Value: 1}, {Key: "_id.task", Value: 1}}).
		SetProjection(bson.D{{Key: "position", Value: 1}, {Key: "ordinal", Value: 1}, {Key: "value.version", Value: 1}})
	docs, err := findRuntimeRows[taskDocument](ctx, s.db.Collection(taskCollection), append(filter, attempt), query)
	if err != nil {
		return false, err
	}
	// MongoDB imports rows in one event position with distinct ordinals.
	// Rotate those compound slots within the group without affecting other tasks.
	type queueSlot struct {
		position int64
		ordinal  int
	}
	seen := make(map[queueSlot]bool, len(docs))
	byID := make(map[string]taskDocument, len(docs))
	order := make([]storage.TaskQueuePosition, 0, len(docs))
	for i, doc := range docs {
		slot := queueSlot{position: doc.Position, ordinal: doc.Ordinal}
		if doc.ID.Scope != target.ID.Scope || doc.ID.Task == "" || byID[doc.ID.Task].ID.Task != "" || seen[slot] {
			return false, errors.New("MongoDB task queue has invalid or duplicate slots")
		}
		byID[doc.ID.Task], seen[slot] = doc, true
		order = append(order, storage.TaskQueuePosition{ID: doc.ID.Task, Position: int64(i)})
	}
	changes, found := storage.ReorderTaskPositions(order, in.TaskID, in.AnchorID, in.Side)
	if !found {
		return false, fault("CONFLICT", "The task order changed. Refresh the board.")
	}
	if len(changes) == 0 {
		return false, nil
	}
	models := make([]mongo.WriteModel, 0, len(changes))
	for _, change := range changes {
		doc, slot := byID[change.ID], docs[change.Position]
		if doc.Value.Version == math.MaxInt64 {
			return false, errors.New("MongoDB task version is exhausted")
		}
		set := bson.D{{Key: "position", Value: slot.Position}, {Key: "ordinal", Value: slot.Ordinal}}
		update := bson.D{{Key: "$set", Value: set}, {Key: "$inc", Value: bson.D{{Key: "value.version", Value: 1}}}}
		filter := bson.D{{Key: "_id", Value: doc.ID}, {Key: "value.version", Value: doc.Value.Version}}
		models = append(models, mongo.NewUpdateOneModel().SetFilter(filter).SetUpdate(update))
		if doc.ID == target.ID {
			target.Position, target.Ordinal = slot.Position, slot.Ordinal
			target.Value.Version++
		}
	}
	result, err := s.db.Collection(taskCollection).BulkWrite(ctx, models)
	if err == nil && result.MatchedCount != int64(len(models)) {
		err = taskVersionConflict()
	}
	return err == nil, err
}
