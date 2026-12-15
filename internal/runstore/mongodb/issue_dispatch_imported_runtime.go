// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// The caller holds the Issue write lock. The first native dispatch starts
// after the imported SQL history. Later writes reuse the persistent counter
// rather than ordering receipts by wall-clock timestamps.
func (r *RunsRepo) nextIssueDispatchSequence(ctx context.Context, issue issueDoc) (int64, error) {
	sequence := issue.DispatchSequence
	if sequence == 0 {
		var latest struct {
			Sequence int64 `bson:"issue_sequence"`
		}
		filter := bson.D{{Key: "issue_id", Value: issue.ID}}
		opts := options.FindOne().SetSort(bson.D{{Key: "issue_sequence", Value: -1}}).
			SetProjection(bson.D{{Key: "issue_sequence", Value: 1}})
		err := r.db.Collection(issueDispatchAttempts).FindOne(ctx, filter, opts).Decode(&latest)
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return 0, err
		}
		sequence = latest.Sequence
	}
	if sequence < 0 || sequence == math.MaxInt64 {
		return 0, runstore.ErrRunDispatchConflict
	}
	return sequence + 1, nil
}

func (r *RunsRepo) importedIssueDispatchHistory(ctx context.Context, issueID, workflowID string) (bool, error) {
	filter := bson.D{{Key: "issue_id", Value: issueID}, {Key: "state", Value: bson.D{{Key: "$in", Value: bson.A{"started", "failed"}}}}}
	if workflowID != "" {
		filter = append(filter, bson.E{Key: "workflow_id", Value: workflowID})
	}
	return hasImportedIssueDispatchDocument(ctx, r.db.Collection(issueDispatchAttempts), filter)
}

func hasImportedIssueDispatchDocument(ctx context.Context, collection *mongo.Collection, filter bson.D) (bool, error) {
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := collection.FindOne(ctx, filter, opts).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}

// Only the first native manual publication can take over a retired SQL
// Task. Its imported attempts remain immutable and the native receipt owns
// the resulting generation from the same transaction as the Run.
func (r *RunsRepo) issueDispatchPredecessor(ctx context.Context, intent IssueDispatchIntent, workflowID string) (domain.Task, error) {
	collection := r.db.Collection(issueDispatchTasks)
	if intent.Mode == "primary" {
		filter := bson.D{{Key: "issue_id", Value: intent.IssueID}, {Key: "project_id", Value: intent.ProjectID},
			{Key: "workflow_id", Value: workflowID}, {Key: "status", Value: issuestore.TaskStatusDispatchAbandoned}}
		rows, err := collection.Find(ctx, filter)
		if err != nil {
			return domain.Task{}, err
		}
		defer rows.Close(ctx)
		var predecessor domain.Task
		for rows.Next(ctx) {
			var doc issueDispatchTaskDoc
			if err := rows.Decode(&doc); err != nil {
				return domain.Task{}, err
			}
			task, err := doc.task()
			if err != nil {
				return domain.Task{}, err
			}
			if task.DispatchMode == "rerun" {
				continue
			}
			if predecessor.ID != "" {
				return domain.Task{}, runstore.ErrRunDispatchConflict
			}
			if err := r.verifyImportedIssueTaskPredecessor(ctx, doc, task); err != nil {
				return domain.Task{}, err
			}
			predecessor = task
		}
		if err := rows.Err(); err != nil || predecessor.ID != "" {
			return predecessor, err
		}
	}
	// The independent SQL and native ID namespaces cannot shadow each other.
	occupied, err := hasImportedIssueDispatchDocument(ctx, collection, idFilter(intent.TaskID(workflowID)))
	if occupied {
		return domain.Task{}, runstore.ErrRunDispatchConflict
	}
	return domain.Task{}, err
}

func (r *RunsRepo) verifyImportedIssueTaskPredecessor(ctx context.Context, doc issueDispatchTaskDoc, task domain.Task) error {
	if !issuestore.IsAbandonedDispatch(task) || task.DispatchGeneration < 0 || task.DispatchGeneration == math.MaxInt64 ||
		(task.DispatchMode != "" && task.DispatchMode != "primary" && task.DispatchMode != "scheduled") {
		return runstore.ErrRunDispatchConflict
	}
	var attempt issueDispatchAttemptDoc
	err := r.db.Collection(issueDispatchAttempts).FindOne(ctx, idFilter(issueDispatchAttemptID{TaskID: task.ID, Generation: task.DispatchGeneration})).Decode(&attempt)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return runstore.ErrRunDispatchConflict
	}
	if err != nil {
		return err
	}
	if attempt.ID.TaskID != doc.ID || attempt.ID.Generation != doc.Generation || attempt.ProjectID != doc.ProjectID ||
		attempt.IssueID != doc.IssueID || attempt.WorkflowID != doc.WorkflowID || attempt.IssueSequence != doc.IssueSequence ||
		attempt.RunID != "" || (attempt.State != "released" && attempt.State != "abandoned") {
		return runstore.ErrRunDispatchConflict
	}
	var reservation domain.Task
	if err := json.Unmarshal(attempt.Reservation, &reservation); err != nil || reservation.ID != task.ID || reservation.IssueID != task.IssueID ||
		reservation.WorkflowID != task.WorkflowID || reservation.DispatchGeneration != task.DispatchGeneration || reservation.RunID != "" ||
		reservation.Status != "queued" || reservation.DispatchMode != task.DispatchMode || !reservation.CreatedAt.Equal(task.CreatedAt) {
		return runstore.ErrRunDispatchConflict
	}
	return nil
}

// issueDispatchReceiptTask verifies the Task identity separately from the
// authenticated command. An alias has to prove its precise imported scope
// and generation on every read before its SQL creation time is restored.
func (r *RunsRepo) issueDispatchReceiptTask(ctx context.Context, receipt issueDispatchReceipt) (domain.Task, error) {
	task := receipt.Task
	if receipt.ProjectID == "" || receipt.ID.IssueID == "" || receipt.ID.Key == "" || receipt.WorkflowID == "" ||
		receipt.TaskID == "" || receipt.RunID == "" || task.ID != receipt.TaskID || task.RunID != receipt.RunID ||
		task.IssueID != receipt.ID.IssueID || task.WorkflowID != receipt.WorkflowID {
		return domain.Task{}, runstore.ErrRunDispatchConflict
	}
	intent := IssueDispatchIntent{IssueID: receipt.ID.IssueID, Key: receipt.ID.Key, Mode: task.DispatchMode}
	if receipt.ImportedFrom == nil {
		if task.DispatchGeneration != 0 || task.ID != intent.TaskID(receipt.WorkflowID) {
			return domain.Task{}, runstore.ErrRunDispatchConflict
		}
		return task, nil
	}
	previous := *receipt.ImportedFrom
	if previous.TaskID != receipt.TaskID || previous.Generation < 0 || previous.Generation == math.MaxInt64 ||
		task.DispatchGeneration != previous.Generation+1 || task.DispatchMode != "primary" || receipt.Lane != "first" ||
		task.DispatchReservedAt == nil || !task.DispatchReservedAt.Equal(receipt.AppliedAt) {
		return domain.Task{}, runstore.ErrRunDispatchConflict
	}
	var doc issueDispatchTaskDoc
	err := r.db.Collection(issueDispatchTasks).FindOne(ctx, idFilter(previous.TaskID)).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Task{}, runstore.ErrRunDispatchConflict
	}
	if err != nil {
		return domain.Task{}, err
	}
	if doc.ProjectID != receipt.ProjectID || doc.IssueID != receipt.ID.IssueID || doc.WorkflowID != receipt.WorkflowID || doc.Generation != previous.Generation {
		return domain.Task{}, runstore.ErrRunDispatchConflict
	}
	historical, err := doc.task()
	if err != nil {
		return domain.Task{}, err
	}
	if err := r.verifyImportedIssueTaskPredecessor(ctx, doc, historical); err != nil {
		return domain.Task{}, err
	}
	if !task.CreatedAt.Equal(historical.CreatedAt.Truncate(time.Millisecond)) {
		return domain.Task{}, runstore.ErrRunDispatchConflict
	}
	task.CreatedAt = historical.CreatedAt
	return task, nil
}
