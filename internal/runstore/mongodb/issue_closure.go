// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var _ issuestore.Closure = (*FixedTargetLifecycle)(nil)

// IssueClosureState uses only the authorized Issue and its latest Task to
// avoid reading its entire history for every detail refresh. Close always
// verifies every related Run in its write transaction.
func (r *FixedTargetLifecycle) IssueClosureState(ctx context.Context, issue domain.Issue) (issuestore.ClosureState, error) {
	state := issuestore.ClosureState{CanReopen: reopenIssueAllowed(issue) == nil}
	if strings.EqualFold(issue.Status, "closed") || issue.Clarification.Status == "analyzing" {
		return state, nil
	}
	if issue.LatestTaskID == "" {
		state.CanClose = true
		return state, nil
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var receipt struct {
		ID       issueDispatchID    `bson:"_id"`
		RunID    string             `bson:"run_id"`
		Progress *issueTaskProgress `bson:"progress,omitempty"`
	}
	opts := options.FindOne().SetProjection(bson.D{{Key: "run_id", Value: 1}, {Key: "progress.status", Value: 1}})
	err := r.db.Collection(issueDispatchReceipts).FindOne(ctx, bson.D{{Key: "task_id", Value: issue.LatestTaskID}}, opts).Decode(&receipt)
	if errors.Is(err, mongo.ErrNoDocuments) {
		// Imported Issues can have Run-only history. The close command can
		// verify the legacy linkage even when no current Task index exists.
		state.CanClose = true
		return state, nil
	}
	if err != nil || receipt.ID.IssueID != issue.ID || receipt.RunID == "" {
		return state, err
	}
	if receipt.Progress != nil && settledIssueTask(receipt.Progress.Status) {
		state.CanClose = true
		return state, nil
	}
	var run runLeaseState
	head := options.FindOne().SetProjection(bson.D{{Key: "status", Value: 1}})
	err = r.db.Collection(runSnapshots).FindOne(ctx, idFilter(receipt.RunID), head).Decode(&run)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return state, nil
	}
	state.CanClose = err == nil && domain.TerminalRunStatus(run.Status)
	return state, err
}

func (r *FixedTargetLifecycle) CloseExecutionIssue(ctx context.Context, issueID, projectID string, actor issuestore.ClosureActor) (domain.Issue, error) {
	return r.changeIssueClosure(ctx, issueID, projectID, actor, false)
}

func (r *FixedTargetLifecycle) ReopenExecutionIssue(ctx context.Context, issueID, projectID string, actor issuestore.ClosureActor) (domain.Issue, error) {
	return r.changeIssueClosure(ctx, issueID, projectID, actor, true)
}

func (r *FixedTargetLifecycle) changeIssueClosure(ctx context.Context, issueID, projectID string, actor issuestore.ClosureActor,
	reopen bool,
) (domain.Issue, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Issue, error) {
		issues := IssuesRepo{db: r.db}
		var zero domain.Issue
		doc, err := issues.lockIssue(ctx, issueID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return zero, issuestore.ErrIssueNotFound
		}
		if err != nil {
			return zero, err
		}
		if doc.ProjectID != projectID {
			return zero, issuestore.ErrIssueScopeChanged
		}
		if doc.Deleting {
			return zero, issuestore.ErrIssueDeleting
		}
		projects := ProjectsRepo{db: r.db}
		project, err := projects.lockProject(ctx, doc.ProjectID, projectMembershipProjection())
		if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (actor.ID <= 0 || !actor.PlatformAdmin && !project.membership().HasWritableMember(actor.ID)) {
			return zero, issuestore.ErrIssueEditForbidden
		}
		if err != nil {
			return zero, err
		}
		issue, err := doc.issue()
		if err != nil {
			return zero, err
		}
		operation := domain.IssueOperation{Actor: actor.Name, ActorUserID: actor.ID, At: time.Now().UTC()}
		if reopen {
			if err := reopenIssueAllowed(issue); err != nil {
				return zero, err
			}
			if issue.DeliveryLocked() {
				issue.DeliveryState = "reopened"
			}
			issue.DeliveryUpdatedAt = operation.At
			issue.Status, issue.CloseSource, issue.AutomationState = "todo", "", "eligible"
			operation.Action, operation.Detail = "reopen", "重新打开需求"
		} else {
			busy, err := r.issueClosureBusy(ctx, issue)
			if err != nil {
				return zero, err
			}
			if busy {
				return zero, issuestore.ErrIssueCloseBusy
			}
			if strings.EqualFold(issue.Status, "closed") {
				return issue, nil
			}
			issue.Status, issue.CloseSource, issue.AutomationState = "closed", "manual", "ignored"
			operation.Action, operation.Detail = "close", "手动关闭需求"
		}
		issue.AppendOperation(operation)
		return issues.saveIssue(ctx, issue, doc, true, false)
	})
}

func reopenIssueAllowed(issue domain.Issue) error {
	if !strings.EqualFold(issue.Status, "closed") && !issue.DeliveryLocked() {
		return issuestore.ErrIssueReopenUnavailable
	}
	if issue.TrackerClosed() {
		return issuestore.ErrIssueReopenTracker
	}
	return nil
}

func (r *RunsRepo) issueClosureBusy(ctx context.Context, issue domain.Issue) (bool, error) {
	return r.checkIssueExecutionHistory(ctx, issue, nil)
}

func (r *RunsRepo) checkIssueExecutionHistory(ctx context.Context, issue domain.Issue, visit func(domain.Run) error) (bool, error) {
	if issue.Clarification.Status == "analyzing" {
		return true, nil
	}
	runs, err := r.issueClosureSnapshots(ctx, bson.D{{Key: "access.issue_id", Value: issue.ID}}, "issue_root_run_history")
	if err != nil {
		return false, err
	}
	byID := make(map[string]runSnapshot, len(runs))
	for _, snapshot := range runs {
		run, err := snapshot.decodeHeader()
		if err != nil || run.ExecutionContext.IssueID != issue.ID {
			return true, nil
		}
		byID[snapshot.ID] = snapshot
	}
	rows, err := r.db.Collection(issueDispatchReceipts).Find(ctx, bson.D{{Key: "_id.issue_id", Value: issue.ID}}, options.Find().SetHint("issue_dispatch_history"))
	if err != nil {
		return false, err
	}
	defer rows.Close(ctx)
	latestVerified := issue.LatestTaskID == ""
	for rows.Next(ctx) {
		var receipt issueDispatchReceipt
		if err := rows.Decode(&receipt); err != nil {
			return false, err
		}
		if receipt.ID.IssueID != issue.ID || receipt.RunID == "" || receipt.TaskID == "" || receipt.Task.ID != receipt.TaskID ||
			receipt.Task.RunID != receipt.RunID || receipt.Task.IssueID != issue.ID || receipt.Task.WorkflowID != receipt.WorkflowID {
			return true, nil
		}
		latestVerified = latestVerified || receipt.TaskID == issue.LatestTaskID
		snapshot, found := byID[receipt.RunID]
		if !found {
			err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(receipt.RunID)).Decode(&snapshot)
			if errors.Is(err, mongo.ErrNoDocuments) {
				if visit != nil {
					return false, issuestore.ErrIssueDeletionUnverified
				}
				if receipt.Progress == nil || receipt.Progress.RunRevision <= 0 || !settledIssueTask(receipt.Progress.Status) {
					return true, nil
				}
				continue
			}
			if err != nil {
				return false, err
			}
			runs = append(runs, snapshot)
			byID[receipt.RunID] = snapshot
		}
		run, err := snapshot.decodeHeader()
		if err != nil || run.IsWorkspace() || snapshot.ParentRunID != "" || run.ExecutionContext.ParentRunID != "" ||
			run.ExecutionContext.ProjectID != receipt.ProjectID || run.ExecutionContext.IssueID != issue.ID ||
			run.ExecutionContext.TaskID != receipt.TaskID || run.WorkflowID != receipt.WorkflowID {
			return true, nil
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	if !latestVerified && !hasLegacyIssueTask(runs, issue.LatestTaskID) {
		task, err := r.importedIssueTaskAtScope(ctx, issue, issue.LatestTaskID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if task.RunID != "" || !settledIssueTask(task.Status) && !issuestore.IsAbandonedDispatch(task) {
			return true, nil
		}
	}
	return r.issueClosureRunsBusy(ctx, runs, visit)
}

func hasLegacyIssueTask(snapshots []runSnapshot, taskID string) bool {
	for _, snapshot := range snapshots {
		run, err := snapshot.decodeHeader()
		if err == nil && run.ExecutionContext.TaskID == taskID && run.ExecutionContext.ParentRunID == "" {
			return true
		}
	}
	return false
}

func settledIssueTask(status string) bool {
	return status == "completed" || status == "cancelled" || status == "failed"
}

func (r *RunsRepo) issueClosureSnapshots(ctx context.Context, filter bson.D, index string) ([]runSnapshot, error) {
	rows, err := r.db.Collection(runSnapshots).Find(ctx, filter, options.Find().SetHint(index).SetBatchSize(32))
	if err != nil {
		return nil, err
	}
	var snapshots []runSnapshot
	err = rows.All(ctx, &snapshots)
	return snapshots, err
}

func (r *RunsRepo) issueClosureRunsBusy(ctx context.Context, queue []runSnapshot, visit func(domain.Run) error) (bool, error) {
	seen := make(map[string]bool, len(queue))
	for cursor := 0; cursor < len(queue); cursor++ {
		snapshot := queue[cursor]
		if seen[snapshot.ID] {
			continue
		}
		seen[snapshot.ID] = true
		run, err := snapshot.decodeHeader()
		if err != nil || run.ExecutionContext.ParentRunID != snapshot.ParentRunID || !domain.TerminalRunStatus(run.Status) {
			return true, nil
		}
		if err := r.loadRunEntries(ctx, &run, snapshot, nodesOnly); err != nil {
			return false, err
		}
		if run.HasActiveNode() {
			return true, nil
		}
		// A settled Run may still be removing old files on an offline Runner.
		// This closure does not delete snapshots or wait for that housekeeping.
		if busy, err := outstandingRunnerWork(ctx, r.db, bson.E{Key: "run_id", Value: run.ID},
			bson.E{Key: "action", Value: bson.D{{Key: "$ne", Value: domain.RunnerTaskActionCleanupRun}}}); busy || err != nil {
			return busy, err
		}
		if snapshot.ParentRunID == "" {
			if busy, err := r.childWorkspaceBusy(ctx, run.ID); busy || err != nil {
				return busy, err
			}
		}
		children, err := r.issueClosureSnapshots(ctx, bson.D{{Key: "parent_run_id", Value: run.ID}}, runParentIndex)
		if err != nil {
			return false, err
		}
		childIDs := make(map[string]bool, len(children))
		for _, child := range children {
			childIDs[child.ID] = true
		}
		for _, node := range run.Nodes {
			if node != nil && node.ChildRunID != "" && !childIDs[node.ChildRunID] {
				return true, nil
			}
		}
		if visit != nil {
			if err := visit(run); err != nil {
				return false, err
			}
		}
		queue = append(queue, children...)
	}
	return false, nil
}

// The Issue fence also serializes a legacy terminal Run becoming active with
// close. Keyed roots keep their existing restart prohibition.
func (r *RunsRepo) guardClosedIssueActivation(ctx context.Context, current domain.Run) error {
	issueID := current.ExecutionContext.IssueID
	parent := current.ExecutionContext.ParentRunID
	for depth := 0; issueID == "" && parent != ""; depth++ {
		if depth >= maxSOPLineage {
			return runstore.ErrRunDispatchClosed
		}
		var snapshot runSnapshot
		err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(parent)).Decode(&snapshot)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return runstore.ErrRunDispatchClosed
		}
		if err != nil {
			return err
		}
		run, err := snapshot.decodeHeader()
		if err != nil {
			return err
		}
		issueID, parent = run.ExecutionContext.IssueID, snapshot.ParentRunID
	}
	if issueID == "" {
		return nil
	}
	issues := IssuesRepo{db: r.db}
	doc, err := issues.lockIssue(ctx, issueID)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return runstore.ErrRunDispatchClosed
	}
	if err != nil {
		return err
	}
	issue, err := doc.issue()
	if err != nil {
		return err
	}
	if doc.Deleting || issue.ExecutionBlockedReason() != "" {
		return runstore.ErrRunDispatchClosed
	}
	return nil
}
