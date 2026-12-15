// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

var _ issuestore.DispatchTaskReader = (*FixedTargetLifecycle)(nil)

func (r *FixedTargetLifecycle) IssueDispatchTask(ctx context.Context, taskID string) (issuestore.ScopedTask, bool, error) {
	task, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (issuestore.ScopedTask, error) {
		var zero issuestore.ScopedTask
		var receipt issueDispatchReceipt
		err := r.db.Collection(issueDispatchReceipts).FindOne(ctx, bson.D{{Key: "task_id", Value: taskID}}).Decode(&receipt)
		if err == nil {
			current, err := r.issueTaskStillInScope(ctx, receipt.ID.IssueID, receipt.ProjectID)
			if err != nil || !current {
				return zero, err
			}
			return r.observedIssueDispatchTask(ctx, receipt)
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return zero, err
		}
		var imported issueDispatchTaskDoc
		err = r.db.Collection(issueDispatchTasks).FindOne(ctx, idFilter(taskID)).Decode(&imported)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return zero, nil
		}
		if err != nil {
			return zero, err
		}
		current, err := r.issueTaskStillInScope(ctx, imported.IssueID, imported.ProjectID)
		if err != nil || !current {
			return zero, err
		}
		task, err := imported.task()
		return issuestore.ScopedTask{Task: task, ProjectID: imported.ProjectID}, err
	})
	return task, err == nil && task.Task.ID != "", err
}

func (r *FixedTargetLifecycle) IssueDispatchTasks(ctx context.Context) ([]issuestore.ScopedTask, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) ([]issuestore.ScopedTask, error) {
		native, err := r.db.Collection(issueDispatchReceipts).Find(ctx, bson.D{})
		if err != nil {
			return nil, err
		}
		var receipts []issueDispatchReceipt
		if err := native.All(ctx, &receipts); err != nil {
			return nil, err
		}
		history, err := r.db.Collection(issueDispatchTasks).Find(ctx, bson.D{})
		if err != nil {
			return nil, err
		}
		var imported []issueDispatchTaskDoc
		if err := history.All(ctx, &imported); err != nil {
			return nil, err
		}
		issueIDs := make([]string, 0, len(receipts)+len(imported))
		for _, receipt := range receipts {
			issueIDs = append(issueIDs, receipt.ID.IssueID)
		}
		for _, doc := range imported {
			issueIDs = append(issueIDs, doc.IssueID)
		}
		slices.Sort(issueIDs)
		projects, err := readIssueProjectIDs(ctx, r.db, slices.Compact(issueIDs))
		if err != nil {
			return nil, err
		}
		tasks := make([]issuestore.ScopedTask, 0, len(receipts)+len(imported))
		published := make(map[string]bool, len(receipts))
		for _, receipt := range receipts {
			published[receipt.TaskID] = true
			if receipt.ProjectID == "" || receipt.ProjectID != projects[receipt.ID.IssueID] {
				continue
			}
			entry, err := r.observedIssueDispatchTask(ctx, receipt)
			if err != nil {
				return nil, err
			}
			tasks = append(tasks, entry)
		}
		for _, doc := range imported {
			if published[doc.ID] || doc.ProjectID == "" || doc.ProjectID != projects[doc.IssueID] {
				continue
			}
			task, err := doc.task()
			if err != nil {
				return nil, err
			}
			tasks = append(tasks, issuestore.ScopedTask{Task: task, ProjectID: doc.ProjectID})
		}
		slices.SortFunc(tasks, func(a, b issuestore.ScopedTask) int {
			if order := b.Task.CreatedAt.Compare(a.Task.CreatedAt); order != 0 {
				return order
			}
			return cmp.Compare(b.Task.ID, a.Task.ID)
		})
		return tasks, nil
	})
}

func (r *RunsRepo) observedIssueDispatchTask(ctx context.Context, receipt issueDispatchReceipt) (issuestore.ScopedTask, error) {
	task, err := r.issueDispatchReceiptTask(ctx, receipt)
	if err != nil {
		return issuestore.ScopedTask{}, err
	}
	if receipt.Progress != nil {
		task.Status, task.UpdatedAt = receipt.Progress.Status, receipt.Progress.UpdatedAt
	}
	return issuestore.ScopedTask{Task: task, ProjectID: receipt.ProjectID}, nil
}

func (r *RunsRepo) issueTaskStillInScope(ctx context.Context, issueID, projectID string) (bool, error) {
	projects, err := readIssueProjectIDs(ctx, r.db, []string{issueID})
	return err == nil && projectID != "" && projects[issueID] == projectID, err
}

func (r *RunsRepo) importedIssueTaskAtScope(ctx context.Context, issue domain.Issue, taskID string) (domain.Task, error) {
	var doc issueDispatchTaskDoc
	filter := bson.D{{Key: "_id", Value: taskID}, {Key: "issue_id", Value: issue.ID}, {Key: "project_id", Value: issue.ProjectID}}
	if err := r.db.Collection(issueDispatchTasks).FindOne(ctx, filter).Decode(&doc); err != nil {
		return domain.Task{}, err
	}
	return doc.task()
}
