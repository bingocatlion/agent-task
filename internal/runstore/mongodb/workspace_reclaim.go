// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (r *RunsRepo) ClaimCheckpointWorkspaceCleanup(runID, token string, revision int, idleAt time.Time) (bool, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (bool, error) {
		snapshot, run, err := r.lockWorkspaceRun(ctx, runID)
		if err != nil {
			return false, err
		}
		if run.Revision != revision || run.Status == "running" || run.Status == "queued" ||
			!run.WorkspaceCleanedAt.IsZero() || run.WorkspaceCleanupNotBefore.After(idleAt) {
			return false, nil
		}
		item, err := r.readWorkspaceCheckpoint(ctx, runID)
		if err != nil {
			return false, err
		}
		if !item.holds(token, run.Generation, snapshot.LeaseState.LeaseReadAt) || item.DeletionClaimed {
			return false, runstore.ErrWorkspaceInUse
		}
		if item.Archive == nil || item.SavedAt == nil || item.Archive.SHA256 == "" || item.Error != "" {
			return false, errors.New("工作区未成功保存，暂缓回收")
		}
		if run.IsWorkspace() {
			busy, err := r.hasWorkspaceConsumers(ctx, run.ID, true, "running", "queued", "waiting")
			if busy || err != nil {
				return false, err
			}
		}
		if !run.IsWorkspace() && (run.Status == "failed" || run.Status == "waiting") {
			idleSince := run.UpdatedAt
			if item.LastUsedAt.After(idleSince) {
				idleSince = item.LastUsedAt
			}
			if !topLevelWorkspaceSOP(run) || (run.ExecutionContext.WorkspaceRunID != "" && run.ExecutionContext.WorkspaceRunID != run.ID) ||
				idleSince.IsZero() || idleAt.Before(idleSince.Add(runstore.WorkspaceFollowUpIdleTTL)) {
				return false, nil
			}
			busy, err := r.activeWorkspaceTree(ctx, run)
			if busy || err != nil {
				return false, err
			}
		} else {
			if item.FollowUp && !item.checkpoint().Released() && idleAt.Before(item.LastUsedAt.Add(runstore.WorkspaceFollowUpIdleTTL)) {
				return false, nil
			}
			busy, err := r.activeWorkspaceNodes(ctx, run.ID)
			if busy || err != nil {
				return false, err
			}
		}
		err = r.markWorkspaceCleaned(ctx, run, idleAt)
		return err == nil, err
	})
}

func (r *RunsRepo) activeWorkspaceTree(ctx context.Context, root domain.Run) (bool, error) {
	queue := []string{root.ID}
	seen := map[string]bool{root.ID: true}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		active, err := r.activeWorkspaceNodes(ctx, id)
		if err != nil || active {
			return active, err
		}
		filter := bson.D{{Key: "parent_run_id", Value: id}}
		opts := options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: 1}})
		rows, err := r.db.Collection(runSnapshots).Find(ctx, filter, opts)
		if err != nil {
			return false, err
		}
		var children []struct {
			ID     string `bson:"_id"`
			Status string `bson:"status"`
		}
		if err := rows.All(ctx, &children); err != nil {
			return false, err
		}
		for _, child := range children {
			if seen[child.ID] {
				return false, errors.New("invalid workspace run lineage")
			}
			if child.Status == "running" || child.Status == "queued" {
				return true, nil
			}
			seen[child.ID] = true
			queue = append(queue, child.ID)
		}
	}
	return false, nil
}

func (r *RunsRepo) ClaimWorkspaceDeletion(runID, token string, revision int, cleanedAt time.Time) error {
	return r.changeWorkspace(context.Background(), runID, func(ctx context.Context, run domain.Run, item *workspaceCheckpointDoc, now time.Time) error {
		if run.Revision != revision || !domain.TerminalRunStatus(run.Status) || !item.holds(token, run.Generation, now) {
			return runstore.ErrWorkspaceInUse
		}
		if run.IsWorkspace() {
			busy, err := r.hasWorkspaceConsumers(ctx, run.ID, false)
			if err != nil {
				return err
			}
			if busy {
				return fmt.Errorf("工作区仍有关联的 LOOP 运行：%w", runstore.ErrWorkspaceInUse)
			}
		}
		busy, err := r.activeWorkspaceNodes(ctx, run.ID)
		if err != nil {
			return err
		}
		if busy {
			return runstore.ErrWorkspaceInUse
		}
		item.DeletionClaimed = true
		return r.markWorkspaceCleaned(ctx, run, cleanedAt)
	})
}

func (r *RunsRepo) RestoreCheckpointWorkspaceBinding(runID, token, host, root string, _ time.Time) error {
	return r.changeWorkspace(context.Background(), runID, func(ctx context.Context, run domain.Run, item *workspaceCheckpointDoc, now time.Time) error {
		if !item.holds(token, run.Generation, now) || item.DeletionClaimed {
			return runstore.ErrWorkspaceInUse
		}
		if item.RestoreStatus == "failed" || item.RestoreStatus != "restoring" &&
			domain.TerminalRunStatus(run.Status) && !run.WorkspaceCleanedAt.IsZero() && item.SavedAt != nil {
			// A synchronous restore has no separate FinishWorkspaceRestore.
			item.RestoreStatus, item.RestoreError = "ready", ""
		}
		run.Revision++
		fields := workspacePlacement(host, root)
		fields = append(fields, bson.E{Key: "workspace_cleaned_at", Value: time.Time{}}, bson.E{Key: "write_revision", Value: run.Revision})
		return r.writeSnapshot(ctx, run, fields)
	})
}

func (r *RunsRepo) FinishWorkspaceRestore(runID, token string, usedAt time.Time, restoreError string) error {
	return r.changeWorkspace(context.Background(), runID, func(_ context.Context, run domain.Run, item *workspaceCheckpointDoc, now time.Time) error {
		if !item.holds(token, run.Generation, now) || item.RestoreStatus != "restoring" {
			return runstore.ErrWorkspaceInUse
		}
		message := restoreError
		if message == "" && !run.WorkspaceCleanedAt.IsZero() {
			message = "工作区恢复尚未完成，请重试"
		}
		item.RestoreStatus, item.RestoreError = "ready", message
		if message != "" {
			item.RestoreStatus = "failed"
		}
		if usedAt.After(item.LastUsedAt) {
			item.LastUsedAt = usedAt.UTC()
		}
		item.clearLease()
		return nil
	})
}

func (r *RunsRepo) deleteWorkspaceState(ctx context.Context, snapshot runSnapshot) error {
	item, err := r.readWorkspaceCheckpoint(ctx, snapshot.ID)
	if err != nil {
		return err
	}
	if item.leasedForRun(snapshot.LeaseState.Lease.Generation, snapshot.LeaseState.LeaseReadAt) && !item.DeletionClaimed {
		return runstore.ErrWorkspaceInUse
	}
	if snapshot.Access != nil && snapshot.Access.Kind == domain.RunKindWorkspace {
		busy, err := r.hasWorkspaceConsumers(ctx, snapshot.ID, false)
		if err != nil {
			return err
		}
		if busy {
			return runstore.ErrWorkspaceInUse
		}
	}
	if err := r.retireWorkspaceArchive(ctx, item.Archive, snapshot.LeaseState.LeaseReadAt); err != nil {
		return err
	}
	_, err = r.db.Collection(workspaceCheckpoints).DeleteOne(ctx, idFilter(snapshot.ID))
	return err
}
