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
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var _ runstore.Decisions = (*RunsRepo)(nil)

// PutRun stores updates to an existing run. Dispatch creation and admission
// are separate commands so an update cannot resurrect a deleted run.
func (r *RunsRepo) PutRun(run domain.Run) error {
	return r.writeRun(run, nil, nil)
}

func (r *RunsRepo) PutRunAtRevision(run domain.Run, revision int) error {
	return r.writeRun(run, &revision, nil)
}

func (r *RunsRepo) writeRun(proposed domain.Run, expectedRevision *int, rejection *runstore.GateRejection) error {
	_, err := r.mutateRun(proposed.ID, func(ctx context.Context, snapshot runSnapshot, current domain.Run) (domain.Run, error) {
		if snapshot.IssueDeletionID != "" {
			return domain.Run{}, runstore.ErrRunDispatchClosed
		}
		next := proposed
		if expectedRevision != nil {
			if current.Revision != *expectedRevision || next.Revision != *expectedRevision {
				return domain.Run{}, runstore.ErrRunDecisionStale
			}
			if current.CancelRequested && liveStatus(current.Status) {
				return domain.Run{}, runstore.ErrRunCancelPending
			}
		}
		now := snapshot.LeaseState.LeaseReadAt
		if current.Generation != next.Generation {
			return domain.Run{}, runstore.ErrRunLeaseLost
		}
		// A human decision can race the scheduler's release after it publishes
		// a waiting gate. The matching graph revision and generation still
		// authorize the decision, but the old owner's lease must remain cleared.
		releasedWaitingDecision := expectedRevision != nil && current.Status == "waiting" && !current.CancelRequested &&
			current.Generation > 0 && current.OwnerInstanceID == "" && current.LeaseUntil.IsZero() && next.OwnerInstanceID != ""
		if releasedWaitingDecision {
			next.OwnerInstanceID, next.LeaseUntil = current.OwnerInstanceID, current.LeaseUntil
		} else if current.OwnerInstanceID != next.OwnerInstanceID || current.OwnerInstanceID != "" && !current.LeaseUntil.After(now) {
			return domain.Run{}, runstore.ErrRunLeaseLost
		}

		// A pause or cancel request changes the public version without
		// replacing the graph. A snapshot from before that control request can
		// still settle observations, but it cannot undo another graph write.
		graphRevision := snapshot.WriteRevision
		if graphRevision == 0 {
			graphRevision = current.Revision
		}
		if next.Revision < graphRevision || next.Revision > current.Revision {
			return domain.Run{}, runstore.ErrRunDecisionStale
		}

		if rejection != nil {
			if err := r.guardGateRejection(ctx, snapshot, current, *rejection); err != nil {
				return domain.Run{}, err
			}
		}
		run, err := r.prepareTransition(ctx, current, next, expectedRevision != nil, now)
		if err != nil {
			return domain.Run{}, err
		}
		counts, err := r.writeRunEntries(ctx, snapshot, current, &run)
		if err != nil {
			return domain.Run{}, err
		}
		fields := bson.D{
			{Key: "has_node_map", Value: snapshot.HasNodeMap || run.Nodes != nil},
			{Key: "has_event_list", Value: snapshot.HasEventList || run.Events != nil},
			{Key: "node_count", Value: counts.nodes}, {Key: "event_count", Value: counts.events},
			{Key: "artifact_count", Value: counts.artifacts}, {Key: "write_revision", Value: run.Revision},
		}
		if err := r.writeSnapshot(ctx, run, fields); err != nil {
			return domain.Run{}, err
		}
		return run, r.projectIssueTaskProgress(ctx, snapshot, run)
	})
	if expectedRevision != nil && errors.Is(err, errRunNotFound) {
		return runstore.ErrRunDecisionStale
	}
	return err
}

func (r *RunsRepo) prepareTransition(ctx context.Context, current, next domain.Run, decision bool, now time.Time) (domain.Run, error) {
	if !liveStatus(next.Status) && next.Status != "queued" && !domain.TerminalRunStatus(next.Status) {
		return domain.Run{}, fmt.Errorf("invalid run status %q", next.Status)
	}
	if current.Status == "queued" || next.Status == "queued" {
		return domain.Run{}, errors.New("queued run must be changed by an admission command")
	}
	if domain.TerminalRunStatus(current.Status) {
		if !domain.TerminalRunStatus(next.Status) {
			if err := r.requireRunRestartable(ctx, current.ID); err != nil {
				return domain.Run{}, err
			}
		}
		if !domain.TerminalRunStatus(next.Status) || next.HasActiveNode() {
			if err := r.guardClosedIssueActivation(ctx, current); err != nil {
				return domain.Run{}, err
			}
		}
	}
	next.UpdatedAt, next.Revision = now, current.Revision+1
	next.Kind, next.WorkflowID, next.CreatedAt = current.Kind, current.WorkflowID, current.CreatedAt
	next.ExecutionContext.ResponsibleUserID = current.ExecutionContext.ResponsibleUserID
	next.AdmissionState = current.AdmissionState
	if next.Status == "succeeded" {
		next.AdmissionState = "released"
	}
	next.QueueEnteredAt, next.ConcurrencyExempt = current.QueueEnteredAt, current.ConcurrencyExempt
	if !current.WorkspaceCleanedAt.IsZero() {
		next.SandboxID = ""
	}
	next.ExecutionContext.ProjectID = current.ExecutionContext.ProjectID
	next.ExecutionContext.ExecutionRunnerID = current.ExecutionContext.ExecutionRunnerID
	next.ExecutionContext.ParentRunID = current.ExecutionContext.ParentRunID
	next.ExecutionContext.WorkspaceRunID = current.ExecutionContext.WorkspaceRunID
	next.ExecutionContext.ExecutionPool = current.ExecutionContext.ExecutionPool
	next.ExecutionContext.ExecutionMode = current.ExecutionContext.ExecutionMode
	if current.ExecutionContext.IssueID != "" {
		next.ExecutionContext.IssueID, next.ExecutionContext.IssueNumber = current.ExecutionContext.IssueID, current.ExecutionContext.IssueNumber
	}
	if current.ExecutionContext.TaskID != "" {
		next.ExecutionContext.TaskID = current.ExecutionContext.TaskID
	}
	if current.ExecutionContext.IssueID == "" && next.ExecutionContext.IssueID != "" {
		if err := r.guardClosedIssueActivation(ctx, next); err != nil {
			return domain.Run{}, err
		}
	}
	if isNestedRunID(current.ID) {
		next.AdmissionState = current.AdmissionState
		next.ExecutionContext.ParentNodeID = current.ExecutionContext.ParentNodeID
		next.ExecutionContext.TraceID = current.ExecutionContext.TraceID
		next.ExecutionContext.IssueID, next.ExecutionContext.IssueNumber = current.ExecutionContext.IssueID, current.ExecutionContext.IssueNumber
		next.ExecutionContext.TaskID = current.ExecutionContext.TaskID
		next.ExecutionContext.ExecutionPinned = current.ExecutionContext.ExecutionPinned
		next.ExecutionContext.RunnerWorkspaceLayout = current.ExecutionContext.RunnerWorkspaceLayout
		next.Repository, next.Repositories = current.Repository, current.Repositories
		next.WorkflowSnapshot.SandboxProfileID = current.WorkflowSnapshot.SandboxProfileID
		next.WorkflowSnapshot.SandboxSnapshot = current.WorkflowSnapshot.SandboxSnapshot
	}
	if current.ExecutionContext.ExecutionPool == domain.ExecutionPoolProjectAuto {
		next.ExecutionContext.ExecutionPinned = current.ExecutionContext.ExecutionPinned
		next.ExecutionContext.RunnerWorkspaceLayout = current.ExecutionContext.RunnerWorkspaceLayout
	}
	clear := decision && (next.Status == "running" || (!next.CancelRequested && !next.PauseRequested))
	if clear {
		next.CancelRequested, next.PauseRequested = false, false
		next.WorkspaceEditorID, next.WorkspaceEditUntil = 0, time.Time{}
	} else {
		next.CancelRequested, next.PauseRequested = current.CancelRequested, current.PauseRequested
		next.WorkspaceEditorID, next.WorkspaceEditUntil = current.WorkspaceEditorID, current.WorkspaceEditUntil
	}
	return next, nil
}

func (r *RunsRepo) RequestRunCancel(id string) (domain.Run, error) {
	return r.requestRunControl(id, true)
}

func (r *RunsRepo) RequestRunPause(id string) (domain.Run, error) {
	return r.requestRunControl(id, false)
}

func (r *RunsRepo) requestRunControl(id string, cancel bool) (domain.Run, error) {
	return r.mutateRun(id, func(ctx context.Context, snapshot runSnapshot, current domain.Run) (domain.Run, error) {
		if !liveStatus(current.Status) {
			return domain.Run{}, errors.New("run is not active")
		}
		if !cancel && current.CancelRequested {
			return domain.Run{}, runstore.ErrRunCancelPending
		}
		graphRevision := snapshot.WriteRevision
		if graphRevision == 0 {
			graphRevision = current.Revision
		}
		current.CancelRequested, current.PauseRequested = cancel, !cancel
		current.Revision++
		current.UpdatedAt = snapshot.LeaseState.LeaseReadAt
		fields := bson.D{{Key: "write_revision", Value: graphRevision}}
		return current, r.writeSnapshot(ctx, current, fields)
	})
}

func (r *RunsRepo) RunControlRequested(id string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	var snapshot runSnapshot
	opts := options.FindOne().SetProjection(bson.D{{Key: "control", Value: 1}})
	snapshots := r.db.Collection(runSnapshots)
	if err := snapshots.FindOne(ctx, idFilter(id), opts).Decode(&snapshot); err != nil {
		return false
	}
	if snapshot.Control != nil {
		return snapshot.Control.Cancel || snapshot.Control.Pause
	}
	// Version 1 did not project the control flags separately.
	if err := snapshots.FindOne(ctx, idFilter(id)).Decode(&snapshot); err != nil {
		return false
	}
	run, err := snapshot.decodeHeader()
	return err == nil && (run.CancelRequested || run.PauseRequested)
}

func (r *RunsRepo) CancelQueuedRun(id string) (bool, error) {
	cancelled, err := r.mutateRun(id, func(ctx context.Context, snapshot runSnapshot, current domain.Run) (domain.Run, error) {
		if current.Status != "queued" {
			return domain.Run{}, nil
		}
		current.Status, current.AdmissionState = "cancelled", "unstarted"
		current.Revision++
		current.UpdatedAt = snapshot.LeaseState.LeaseReadAt
		fields := bson.D{{Key: "write_revision", Value: current.Revision}}
		if snapshot.QueueKind != "" {
			fields = append(fields, bson.E{Key: "queue_kind", Value: ""})
		}
		if err := r.writeSnapshot(ctx, current, fields); err != nil {
			return domain.Run{}, err
		}
		return current, r.projectIssueTaskProgress(ctx, snapshot, current)
	})
	return cancelled.ID != "", err
}

func (r *RunsRepo) mutateRun(id string, apply func(context.Context, runSnapshot, domain.Run) (domain.Run, error)) (domain.Run, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.Run, error) {
		var snapshot runSnapshot
		if err := r.lockRun(ctx, id, nil, &snapshot); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return domain.Run{}, errRunNotFound
			}
			return domain.Run{}, err
		}
		run, err := snapshot.decodeHeader()
		if err != nil {
			return domain.Run{}, err
		}
		return apply(ctx, snapshot, run)
	})
}

func (r *RunsRepo) writeSnapshot(ctx context.Context, run domain.Run, fields bson.D) error {
	payload, err := encodeRunHeader(run)
	if err != nil {
		return err
	}
	fields = append(fields,
		bson.E{Key: "payload", Value: payload},
		bson.E{Key: "parent_run_id", Value: run.ExecutionContext.ParentRunID},
		bson.E{Key: "workspace_run_id", Value: run.ExecutionContext.WorkspaceRunID},
		bson.E{Key: "access", Value: accessFieldsForRun(run.Kind, run.ExecutionContext.IssueID, run.ExecutionContext.ResponsibleUserID)},
		bson.E{Key: "status", Value: run.Status},
		bson.E{Key: "timeline", Value: timelineCountersFor(run)},
		bson.E{Key: "admission_state", Value: run.AdmissionState},
		bson.E{Key: "control", Value: runControl{Cancel: run.CancelRequested, Pause: run.PauseRequested}},
	)
	_, err = r.db.Collection(runSnapshots).UpdateOne(ctx, idFilter(run.ID), setFields(fields))
	return err
}

func liveStatus(status string) bool { return status == "running" || status == "waiting" }
