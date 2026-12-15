// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// The original Task in an issue dispatch receipt is the acknowledgement.
// Its observed lifecycle changes separately, under the same Run transaction.
type issueTaskProgress struct {
	Status      string    `bson:"status"`
	RunRevision int       `bson:"run_revision"`
	UpdatedAt   time.Time `bson:"updated_at"`
}

var errIssueTaskProgressMismatch = errors.New("inconsistent MongoDB issue Task progress")

func (r *RunsRepo) projectIssueTaskProgress(ctx context.Context, previous runSnapshot, run domain.Run) error {
	target := run.ExecutionContext
	if target.IssueID == "" || target.TaskID == "" || target.ParentRunID != "" || isNestedRunID(run.ID) || run.IsWorkspace() {
		return nil
	}
	if run.Status == previous.LeaseState.Status && !domain.TerminalRunStatus(run.Status) {
		return nil
	}
	collection := r.db.Collection(issueDispatchReceipts)
	var receipt issueDispatchReceipt
	err := collection.FindOne(ctx, bson.D{{Key: "run_id", Value: run.ID}}).Decode(&receipt)
	if errors.Is(err, mongo.ErrNoDocuments) {
		// An older root may carry Issue/Task identifiers without a receipt.
		return nil
	}
	if err != nil {
		return err
	}
	_, err = r.storeIssueTaskProgress(ctx, receipt, run, false)
	return err
}

func (r *RunsRepo) storeIssueTaskProgress(ctx context.Context, receipt issueDispatchReceipt, run domain.Run, settledOnly bool) (bool, error) {
	target := run.ExecutionContext
	if target.IssueID == "" || target.TaskID == "" || target.ParentRunID != "" || isNestedRunID(run.ID) || run.IsWorkspace() ||
		receipt.RunID != run.ID || receipt.ProjectID != target.ProjectID || receipt.ID.IssueID != target.IssueID || receipt.TaskID != target.TaskID ||
		receipt.WorkflowID != run.WorkflowID || receipt.Task.ID != target.TaskID || receipt.Task.IssueID != target.IssueID ||
		receipt.Task.RunID != run.ID || receipt.Task.WorkflowID != run.WorkflowID {
		return false, fmt.Errorf("%w: issue dispatch lifecycle linkage", errIssueTaskProgressMismatch)
	}
	if receipt.ImportedFrom != nil || receipt.Task.DispatchGeneration != 0 {
		if _, err := r.issueDispatchReceiptTask(ctx, receipt); err != nil {
			return false, fmt.Errorf("%w: %w", errIssueTaskProgressMismatch, err)
		}
	}
	status := issuestore.TaskStatusFromRun(run.Status)
	if status == "" {
		return false, nil
	}
	if settledOnly || status == "failed" || status == "cancelled" {
		active, err := r.activeWorkspaceNodes(ctx, run.ID)
		if err != nil {
			return false, err
		}
		if active {
			if settledOnly {
				return false, nil
			}
			status = "running"
		}
	}
	if progress := receipt.Progress; progress != nil {
		if progress.RunRevision > run.Revision || progress.RunRevision == run.Revision && progress.Status != status {
			return false, fmt.Errorf("%w: issue dispatch revision", errIssueTaskProgressMismatch)
		}
		if progress.Status == status {
			return false, nil
		}
	}

	issues := IssuesRepo{db: r.db}
	issue, err := issues.lockIssue(ctx, receipt.ID.IssueID)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return false, err
	}
	if err == nil && !issue.Deleting && issue.ProjectID == receipt.ProjectID {
		current, err := issue.issue()
		if err != nil {
			return false, fmt.Errorf("%w: invalid linked issue projection", errIssueTaskProgressMismatch)
		}
		if current.LatestTaskID == receipt.TaskID {
			status := issuestore.IssueStatusFromLatestTask(current, status)
			if current.Status != status {
				current.Status = status
				if _, err := issues.saveIssue(ctx, current, issue, true, false); err != nil {
					return false, err
				}
			}
		}
	}
	progress := issueTaskProgress{Status: status, RunRevision: run.Revision, UpdatedAt: run.UpdatedAt}
	result, err := r.db.Collection(issueDispatchReceipts).UpdateOne(ctx, idFilter(receipt.ID), setFields(bson.D{{Key: "progress", Value: progress}}))
	if err == nil && result.MatchedCount != 1 {
		return false, errors.New("missing MongoDB issue task progress target")
	}
	return err == nil, err
}
