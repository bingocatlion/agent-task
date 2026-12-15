// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runnertaskstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// ReleaseCleanedRunAdmission is the fixed-Runner terminal cleanup boundary.
// A workspace claim is not proof that a registered Runner removed its files.
func (r *FixedTargetLifecycle) ReleaseCleanedRunAdmission(id, eventMessage string) (bool, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (bool, error) {
		var observed runSnapshot
		if err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(id)).Decode(&observed); err != nil {
			return false, err
		}
		if !canReleaseFixedSlot(observed) {
			return false, nil
		}
		run, err := observed.decodeHeader()
		if err != nil {
			return false, err
		}
		runnerID := run.ExecutionContext.ExecutionRunnerID
		if runnerID == "" {
			return false, errors.New("fixed admission run is missing its Runner")
		}
		if err := r.lockAdmissionBucket(ctx, observed.AdmissionBucket); err != nil {
			return false, err
		}
		// Runner queue writers take the Runner fence before the run or task.
		// Hold the same fence while checking remote cleanup evidence.
		_, runnerErr := (&RunnersRepo{db: r.db}).lockActiveRunner(ctx, runnerID)
		if runnerErr != nil && !errors.Is(runnerErr, runnerstore.ErrNotFound) {
			return false, runnerErr
		}
		var locked runSnapshot
		if err := r.lockRun(ctx, id, nil, &locked); err != nil {
			return false, err
		}
		if !canReleaseFixedSlot(locked) || locked.AdmissionBucket != observed.AdmissionBucket {
			return false, nil
		}
		run, err = locked.decodeHeader()
		if err != nil {
			return false, err
		}
		if err := r.loadRunEntries(ctx, &run, locked, nodesOnly); err != nil {
			return false, err
		}
		if run.IsWorkspace() || run.WorkflowID == domain.FreeCollaborationWorkflowID || run.HasActiveNode() {
			return false, nil
		}
		checkpoint, err := r.readWorkspaceCheckpoint(ctx, id)
		if err != nil || checkpoint.leased(locked.LeaseState.LeaseReadAt) {
			return false, err
		}
		if outstanding, err := outstandingDispatchRunnerWork(ctx, r.db, id); err != nil || outstanding {
			return false, err
		}
		if outstanding, err := r.childWorkspaceBusy(ctx, id); err != nil || outstanding {
			return false, err
		}
		if runnerErr == nil {
			complete, err := r.runnerCleanupCompleted(ctx, id, runnerID, run.WorkspaceCleanedAt)
			if err != nil || !complete {
				return false, err
			}
		}
		run.AdmissionState = "released"
		if eventMessage != "" {
			return true, r.settleQueuedHead(ctx, run, locked, "workspace.reclaimed", eventMessage)
		}
		run.Revision++
		return true, r.writeSnapshot(ctx, run, bson.D{{Key: "write_revision", Value: run.Revision}})
	})
}

func canReleaseFixedSlot(snapshot runSnapshot) bool {
	return validFixedBucket(snapshot.AdmissionBucket) && snapshot.AdmissionState == "held" &&
		domain.TerminalRunStatus(snapshot.LeaseState.Status) && snapshot.ParentRunID == "" &&
		!snapshot.LeaseState.WorkspaceCleanedAt.IsZero()
}

func (r *FixedTargetLifecycle) runnerCleanupCompleted(ctx context.Context, runID, runnerID string, after time.Time) (bool, error) {
	filter := bson.D{
		{Key: "run_id", Value: runID}, {Key: "runner_id", Value: runnerID},
		{Key: "action", Value: domain.RunnerTaskActionCleanupRun}, {Key: "status", Value: domain.RunnerTaskSuccess},
		{Key: "completed_at_ns", Value: bson.D{{Key: "$gte", Value: after.UnixNano()}}},
	}
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := r.db.Collection(runnerTasks).FindOne(ctx, filter, opts).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}

func (r *RunnersRepo) ensureFixedRunCanQueue(ctx context.Context, task domain.RunnerTask) error {
	// Post-run actions like workspace cleanup, previews and branch delivery
	// have their own grants. Only ordinary executions/integration are bound
	// to the live admission slot. Standalone tasks do not have a run row.
	if task.RunID == "" || (task.Action != "" && task.Action != domain.RunnerTaskActionIntegrate) {
		return nil
	}
	if isNestedRunID(task.RunID) {
		return (&RunsRepo{db: r.db}).ensureChildCanQueue(ctx, task)
	}
	filter := append(idFilter(task.RunID), bson.E{Key: "admission_bucket", Value: bson.D{{Key: "$gt", Value: ""}}})
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	if err := r.db.Collection(runSnapshots).FindOne(ctx, filter, opts).Err(); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil
		}
		return err
	}
	runs := &RunsRepo{db: r.db}
	var locked runSnapshot
	if err := runs.lockRun(ctx, task.RunID, nil, &locked); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return runnertaskstore.ErrTaskConflict
		}
		return err
	}
	if locked.AdmissionState != "held" || locked.LeaseState.Status != "running" ||
		locked.Control != nil && (locked.Control.Cancel || locked.Control.Pause) {
		return runnertaskstore.ErrTaskConflict
	}
	run, err := locked.decodeHeader()
	if err != nil {
		return err
	}
	if run.ExecutionContext.ExecutionRunnerID != task.RunnerID ||
		run.ExecutionContext.ExecutionPool == domain.ExecutionPoolProjectAuto && locked.FixedFirstClaim {
		return runnertaskstore.ErrTaskConflict
	}
	return nil
}
