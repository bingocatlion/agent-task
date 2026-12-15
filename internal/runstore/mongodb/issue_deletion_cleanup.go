// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (r *FixedTargetLifecycle) advanceIssueDeletion(ctx context.Context, doc issueDoc, command issueDeletionCommand) (issuestore.DeletionStep, error) {
	var zero issuestore.DeletionStep
	filter := bson.D{{Key: "_id.issue_id", Value: command.IssueID}, {Key: "removed", Value: false}}
	opts := options.FindOne().SetSort(bson.D{{Key: "depth", Value: -1}, {Key: "_id.run_id", Value: -1}}).
		SetHint("issue_deletion_next_run")
	var member issueDeletionRun
	collection := r.db.Collection(issueDeletionRuns)
	err := collection.FindOne(ctx, filter, opts).Decode(&member)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return r.finishIssueDeletion(ctx, doc, command)
	}
	if err != nil {
		return zero, err
	}
	root := member
	if member.RootID != member.ID.RunID {
		err := collection.FindOne(ctx, idFilter(issueDeletionRunID{IssueID: command.IssueID, RunID: member.RootID})).Decode(&root)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return zero, issuestore.ErrIssueDeletionUnverified
		}
		if err != nil {
			return zero, err
		}
	}
	if root.Depth != 0 || root.RootID != root.ID.RunID || root.Removed {
		return zero, issuestore.ErrIssueDeletionUnverified
	}
	rootSnapshot, rootRun, err := r.lockIssueDeletionRun(ctx, command, root)
	if err != nil {
		return zero, err
	}
	if !root.NeverStarted {
		if rootRun.WorkspaceCleanedAt.IsZero() {
			return issuestore.DeletionStep{CleanupRunID: rootRun.ID}, nil
		}
		complete, err := r.runnerCleanupCompleted(ctx, rootRun.ID, root.RunnerID, rootRun.WorkspaceCleanedAt)
		if err != nil {
			return zero, err
		}
		if !complete {
			return issuestore.DeletionStep{CleanupRunID: rootRun.ID}, nil
		}
	}
	snapshot, run := rootSnapshot, rootRun
	if member.ID != root.ID {
		snapshot, run, err = r.lockIssueDeletionRun(ctx, command, member)
		if err != nil {
			return zero, err
		}
		if run.ExecutionContext.WorkspaceRunID != rootRun.ID || root.NeverStarted {
			return zero, issuestore.ErrIssueDeletionUnverified
		}
	}
	if busy, err := r.activeWorkspaceNodes(ctx, snapshot.ID); err != nil || busy {
		if err == nil {
			err = issuestore.ErrIssueBusy
		}
		return zero, err
	}
	if busy, err := outstandingRunnerWork(ctx, r.db, bson.E{Key: "run_id", Value: snapshot.ID},
		bson.E{Key: "action", Value: bson.D{{Key: "$ne", Value: domain.RunnerTaskActionCleanupRun}}}); err != nil || busy {
		if err == nil {
			err = issuestore.ErrIssueBusy
		}
		return zero, err
	}
	child := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err = r.db.Collection(runSnapshots).FindOne(ctx, bson.D{{Key: "parent_run_id", Value: run.ID}}, child).Err()
	if err == nil {
		return zero, issuestore.ErrIssueDeletionUnverified
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return zero, err
	}
	if err := r.projectIssueTaskProgress(ctx, snapshot, run); err != nil {
		return zero, err
	}
	if err := r.deleteRunProjection(ctx, snapshot); err != nil {
		return zero, err
	}
	result, err := collection.UpdateOne(ctx, append(idFilter(member.ID), bson.E{Key: "removed", Value: false}),
		setFields(bson.D{{Key: "removed", Value: true}, {Key: "cleanup_at", Value: rootRun.WorkspaceCleanedAt}}))
	if err == nil && result.MatchedCount != 1 {
		return zero, issuestore.ErrIssueDeletionUnverified
	}
	return zero, err
}

func (r *RunsRepo) lockIssueDeletionRun(ctx context.Context, command issueDeletionCommand, member issueDeletionRun) (runSnapshot, domain.Run, error) {
	var snapshot runSnapshot
	if err := r.lockRun(ctx, member.ID.RunID, nil, &snapshot); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			err = issuestore.ErrIssueDeletionUnverified
		}
		return snapshot, domain.Run{}, err
	}
	run, err := snapshot.decodeHeader()
	if err != nil {
		return snapshot, domain.Run{}, err
	}
	if snapshot.IssueDeletionID != command.IssueID || run.ExecutionContext.ProjectID != command.ProjectID ||
		run.ExecutionContext.ParentRunID != member.ParentID || run.ExecutionContext.ExecutionRunnerID != member.RunnerID ||
		!domain.TerminalRunStatus(run.Status) || run.Status != member.Terminal || run.Generation != member.Generation || run.Revision < member.Revision {
		return snapshot, domain.Run{}, issuestore.ErrIssueDeletionUnverified
	}
	checkpoint, err := r.readWorkspaceCheckpoint(ctx, run.ID)
	if err == nil && checkpoint.leased(snapshot.LeaseState.LeaseReadAt) {
		err = issuestore.ErrIssueBusy
	}
	return snapshot, run, err
}

func (r *RunsRepo) finishIssueDeletion(ctx context.Context, doc issueDoc, command issueDeletionCommand) (issuestore.DeletionStep, error) {
	var zero issuestore.DeletionStep
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := r.db.Collection(runSnapshots).FindOne(ctx, bson.D{{Key: "access.issue_id", Value: command.IssueID}}, opts).Err()
	if err == nil {
		return zero, issuestore.ErrIssueDeletionUnverified
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return zero, err
	}
	refs := make([]assetFileRef, 0, len(doc.Images))
	for _, image := range doc.Images {
		refs = append(refs, image.File)
	}
	assets := AssetsRepo{db: r.db}
	if err := assets.retireAssetFiles(ctx, refs); err != nil {
		return zero, err
	}
	if _, err := r.db.Collection(issueComments).DeleteMany(ctx, bson.D{{Key: "issue_id", Value: command.IssueID}}); err != nil {
		return zero, err
	}
	removed, err := r.db.Collection(issueEntries).DeleteOne(ctx, append(idFilter(command.IssueID), bson.E{Key: "deleting", Value: true}))
	if err != nil {
		return zero, err
	}
	if removed.DeletedCount != 1 {
		return zero, issuestore.ErrIssueDeletionUnverified
	}
	_, err = r.db.Collection(issueDeletionCommands).UpdateOne(ctx, idFilter(command.IssueID),
		setFields(bson.D{{Key: "completed_at", Value: time.Now().UTC()}}))
	return issuestore.DeletionStep{Done: err == nil}, err
}
