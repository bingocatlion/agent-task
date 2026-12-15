// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var _ runstore.Workspaces = (*RunsRepo)(nil)
var _ runstore.WorkspaceResourceReader = (*RunsRepo)(nil)

func backfillRunWorkspaceConsumers(ctx context.Context, db *mongo.Database) error {
	filter := bson.D{{Key: "workspace_run_id", Value: bson.D{{Key: "$exists", Value: false}}}}
	return backfillProjection(ctx, db.Collection(runSnapshots), filter, func(row projectionRow) (bson.E, error) {
		var source struct {
			ID      string `json:"id"`
			Context struct {
				ProjectID      string `json:"projectId"`
				WorkspaceRunID string `json:"workspaceRunId"`
			} `json:"executionContext"`
		}
		id, valid := row.ID.(string)
		if err := json.Unmarshal(row.Entry.Payload, &source); err != nil || !valid || id == "" || id != source.ID ||
			row.ProjectID == nil || *row.ProjectID != source.Context.ProjectID {
			return bson.E{}, errors.New("invalid stored run workspace source")
		}
		return bson.E{Key: "workspace_run_id", Value: source.Context.WorkspaceRunID}, nil
	})
}

func (r *RunsRepo) HasWorkspaceSOPRuns(runID string, statuses ...string) (bool, error) {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	return r.hasWorkspaceConsumers(ctx, runID, len(statuses) != 0, statuses...)
}

func statusIn(statuses ...string) bson.E {
	return bson.E{Key: "status", Value: bson.D{{Key: "$in", Value: statuses}}}
}

func (r *RunsRepo) hasWorkspaceConsumers(ctx context.Context, runID string, waitingHoldsSlot bool, statuses ...string) (bool, error) {
	filter := bson.D{{Key: "workspace_run_id", Value: runID}}
	filter = append(filter, bson.E{Key: "_id", Value: bson.D{{Key: "$ne", Value: runID}}})
	if len(statuses) > 0 {
		filter = append(filter, statusIn(statuses...))
	}
	if waitingHoldsSlot {
		filter = append(filter, bson.E{Key: "$or", Value: bson.A{
			bson.D{{Key: "status", Value: bson.D{{Key: "$ne", Value: "waiting"}}}},
			bson.D{{Key: "parent_run_id", Value: ""}, {Key: "admission_state", Value: bson.D{{Key: "$ne", Value: "released"}}}},
		}})
	}
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := r.db.Collection(runSnapshots).FindOne(ctx, filter, opts).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}

func (r *RunsRepo) walkWorkspaceRuns(ctx context.Context, filter bson.D, visit func(domain.Run)) error {
	rows, err := r.db.Collection(runSnapshots).Find(ctx, filter)
	if err != nil {
		return err
	}
	defer rows.Close(ctx)
	for rows.Next(ctx) {
		var snapshot runSnapshot
		if err := rows.Decode(&snapshot); err != nil {
			return err
		}
		run, err := snapshot.decodeHeader()
		if err != nil {
			return err
		}
		visit(run)
	}
	return rows.Err()
}

func (r *RunsRepo) workspaceCandidates(filter bson.D, accepts func(domain.Run) bool) []domain.Run {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	var runs []domain.Run
	if err := r.walkWorkspaceRuns(ctx, filter, func(run domain.Run) {
		if accepts(run) {
			runs = append(runs, run)
		}
	}); err != nil {
		return nil
	}
	return runs
}

func (r *RunsRepo) TerminalWorkspaceCleanupRuns() []domain.Run {
	filter := bson.D{{Key: "$or", Value: bson.A{
		bson.D{statusIn("succeeded", "cancelled")},
		bson.D{{Key: "status", Value: "failed"}, {Key: "admission_state", Value: "held"},
			{Key: "admission_bucket", Value: bson.D{{Key: "$gt", Value: ""}}}},
		bson.D{{Key: "status", Value: "failed"}, {Key: "parent_run_id", Value: ""},
			{Key: "issue_deletion_id", Value: bson.D{{Key: "$gt", Value: ""}}}},
	}}}
	return r.workspaceCandidates(filter, func(domain.Run) bool { return true })
}

func topLevelWorkspaceSOP(run domain.Run) bool {
	return run.ExecutionContext.ParentRunID == "" && !run.IsWorkspace() && run.WorkflowID != domain.FreeCollaborationWorkflowID
}

func (r *RunsRepo) IdleReclaimableSOPRuns(idleBefore time.Time) []domain.Run {
	now := time.Now().UTC()
	return r.workspaceCandidates(bson.D{statusIn("failed", "waiting"), {Key: "workspace_cleaned_at", Value: time.Time{}}}, func(run domain.Run) bool {
		return topLevelWorkspaceSOP(run) && !run.UpdatedAt.After(idleBefore) && !run.WorkspaceCleanupNotBefore.After(now)
	})
}

func (r *RunsRepo) CleanedSOPRunsHoldingAdmission() []domain.Run {
	filter := bson.D{
		{Key: "status", Value: bson.D{{Key: "$nin", Value: bson.A{"running", "queued"}}}},
		{Key: "workspace_cleaned_at", Value: bson.D{{Key: "$gt", Value: time.Time{}}}},
		{Key: "admission_state", Value: bson.D{{Key: "$nin", Value: bson.A{"released", "unstarted"}}}},
	}
	return r.workspaceCandidates(filter, topLevelWorkspaceSOP)
}

func (r *RunsRepo) IdleSandboxRunIDs(failedBefore, waitingBefore time.Time) []string {
	var ids []string
	for _, run := range r.workspaceCandidates(bson.D{statusIn("failed", "waiting"), {Key: "workspace_cleaned_at", Value: time.Time{}}}, func(run domain.Run) bool {
		return run.Status == "failed" && run.UpdatedAt.Before(failedBefore) || run.Status == "waiting" && run.UpdatedAt.Before(waitingBefore)
	}) {
		ids = append(ids, run.ID)
	}
	return ids
}

func (r *RunsRepo) LiveWorkspaceResources(ctx context.Context) ([]string, []domain.DockerfileDefinition, error) {
	type resources struct {
		ids     []string
		recipes []domain.DockerfileDefinition
	}
	keep, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (resources, error) {
		leased, err := r.activeWorkspaceLeaseIDs(ctx)
		if err != nil {
			return resources{}, err
		}
		filter := bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "workspace_cleaned_at", Value: time.Time{}}},
			bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: leased}}}},
		}}}
		var keep resources
		seen := map[string]bool{}
		err = r.walkWorkspaceRuns(ctx, filter, func(run domain.Run) {
			for _, id := range []string{run.ID, run.ExecutionContext.WorkspaceRunID} {
				if id != "" && !seen[id] {
					keep.ids = append(keep.ids, id)
					seen[id] = true
				}
			}
			if spec := run.WorkflowSnapshot.SandboxSnapshot; spec != nil && spec.Dockerfile != nil && strings.TrimSpace(spec.Dockerfile.Content) != "" {
				keep.recipes = append(keep.recipes, *spec.Dockerfile)
			}
		})
		return keep, err
	})
	return keep.ids, keep.recipes, err
}

func (r *RunsRepo) LiveSandboxRunIDs() []string {
	ids, _, _ := r.LiveWorkspaceResources(context.Background())
	return ids
}

func (r *RunsRepo) LiveSandboxDockerfiles() []domain.DockerfileDefinition {
	_, recipes, _ := r.LiveWorkspaceResources(context.Background())
	return recipes
}

func (r *RunsRepo) ClaimRunWorkspaceCleanup(runID string, now time.Time) (bool, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (bool, error) {
		snapshot, run, err := r.lockWorkspaceRun(ctx, runID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		// A failed fixed run cannot be retried under the original dispatch
		// key. Fence its cleanup without waiting for a conversation archive.
		failedFixed := run.Status == "failed" && run.AdmissionState == "held" &&
			run.ExecutionContext.ExecutionPinned && validFixedBucket(snapshot.AdmissionBucket)
		deletingRoot := snapshot.IssueDeletionID != "" && snapshot.ParentRunID == "" && domain.TerminalRunStatus(run.Status)
		if !deletingRoot && (run.Status != "succeeded" && run.Status != "cancelled" && !failedFixed ||
			run.WorkspaceCleanupNotBefore.After(now)) || !run.WorkspaceCleanedAt.IsZero() {
			return false, nil
		}
		checkpoint, err := r.readWorkspaceCheckpoint(ctx, runID)
		if err != nil || checkpoint.leasedForRun(run.Generation, snapshot.LeaseState.LeaseReadAt) {
			return false, err
		}
		// A saved archive alone does not delay the original cleanup. A restored
		// checkout remains available for follow-up work after its lease ends.
		if !deletingRoot && checkpoint.RestoreStatus == "ready" && checkpoint.FollowUp && !checkpoint.checkpoint().Released() &&
			now.Before(checkpoint.LastUsedAt.Add(runstore.WorkspaceFollowUpIdleTTL)) {
			return false, nil
		}
		if run.IsWorkspace() {
			busy, err := r.hasWorkspaceConsumers(ctx, runID, true, "running", "queued", "waiting")
			if busy || err != nil {
				return false, err
			}
		}
		if validFixedBucket(snapshot.AdmissionBucket) {
			busy, err := r.childWorkspaceBusy(ctx, runID)
			if busy || err != nil {
				return false, err
			}
		}
		busy, err := r.activeWorkspaceNodes(ctx, runID)
		if busy || err != nil {
			return false, err
		}
		err = r.markWorkspaceCleaned(ctx, run, now)
		return err == nil, err
	})
}

func (r *RunsRepo) ResetRunWorkspaceCleanup(runID string) error {
	return r.resetWorkspaceCleanup(runID, time.Time{}, false)
}

func (r *RunsRepo) ResetSettledRunWorkspaceCleanup(runID string, cleanedAt, _ time.Time) error {
	return r.resetWorkspaceCleanup(runID, cleanedAt, true)
}

func (r *RunsRepo) resetWorkspaceCleanup(runID string, cleanedAt time.Time, settled bool) error {
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		snapshot, run, err := r.lockWorkspaceRun(ctx, runID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, nil
		}
		if err != nil {
			return struct{}{}, err
		}
		if run.WorkspaceCleanedAt.IsZero() || settled &&
			(!run.WorkspaceCleanedAt.Equal(cleanedAt.Truncate(time.Millisecond)) || run.Status == "running" || run.Status == "queued") {
			return struct{}{}, nil
		}
		checkpoint, err := r.readWorkspaceCheckpoint(ctx, runID)
		if err != nil || checkpoint.leasedForRun(run.Generation, snapshot.LeaseState.LeaseReadAt) {
			return struct{}{}, err
		}
		fields := setFields(bson.D{{Key: "workspace_cleaned_at", Value: time.Time{}}})
		_, err = r.db.Collection(runSnapshots).UpdateOne(ctx, idFilter(runID), fields)
		return struct{}{}, err
	})
	return err
}

func (r *RunsRepo) lockWorkspaceRun(ctx context.Context, id string) (runSnapshot, domain.Run, error) {
	var snapshot runSnapshot
	if err := r.lockRun(ctx, id, nil, &snapshot); err != nil {
		return snapshot, domain.Run{}, err
	}
	run, err := snapshot.decodeHeader()
	return snapshot, run, err
}

func (r *RunsRepo) activeWorkspaceNodes(ctx context.Context, runID string) (bool, error) {
	var snapshot runSnapshot
	if err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(runID)).Decode(&snapshot); err != nil {
		return false, err
	}
	run := domain.Run{ID: runID}
	if err := r.loadRunEntries(ctx, &run, snapshot, nodesOnly); err != nil {
		return false, err
	}
	return run.HasActiveNode(), nil
}

func (r *RunsRepo) markWorkspaceCleaned(ctx context.Context, run domain.Run, now time.Time) error {
	run.SandboxID = ""
	return r.writeSnapshot(ctx, run, bson.D{{Key: "workspace_cleaned_at", Value: now.UTC().Truncate(time.Millisecond)}})
}
