// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var errRunNotFound = errors.New("run not found")

func (r *RunsRepo) RunState(id string) (domain.Run, bool) {
	run, err := r.ReadRunSnapshot(id)
	return run, err == nil && run.ID != ""
}

func (r *RunsRepo) ReadRunSnapshot(id string) (domain.Run, error) {
	run, err := r.runView(id, runState)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Run{}, nil
	}
	return run, err
}

func (r *RunsRepo) RunProgress(id string) (domain.Run, bool) {
	run, err := r.runView(id, runProgress)
	return run, err == nil
}

func (r *RunsRepo) RunWithNodes(id string) (domain.Run, error) {
	run, err := r.runView(id, nodesOnly)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Run{}, nil
	}
	return run, err
}

func (r *RunsRepo) runView(id string, view runView) (domain.Run, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.Run, error) {
		return r.readRun(ctx, id, view)
	})
}

func (r *RunsRepo) ReadRunStatus(ctx context.Context, id string) (string, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var summary struct {
		Status string `bson:"status"`
	}
	opts := options.FindOne().SetProjection(bson.D{{Key: "status", Value: 1}})
	err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(id), opts).Decode(&summary)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return "", false, nil
	}
	return summary.Status, err == nil, err
}

// RunsForRecovery reads only live headers. Lease acquisition still fences
// each candidate against changes after this list was read.
func (r *RunsRepo) RunsForRecovery() ([]domain.Run, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := bson.D{{Key: "status", Value: bson.D{{Key: "$in", Value: bson.A{"running", "waiting"}}}}}
	rows, err := r.db.Collection(runSnapshots).Find(ctx, filter)
	if err != nil {
		return nil, err
	}
	defer rows.Close(ctx)
	runs := []domain.Run{}
	for rows.Next(ctx) {
		var snapshot runSnapshot
		if err := rows.Decode(&snapshot); err != nil {
			return nil, err
		}
		run, err := snapshot.decodeHeader()
		if err != nil {
			return nil, err
		}
		if isNestedRunID(run.ID) && run.Status == "waiting" && !run.CancelRequested {
			run, err = r.reconcileDetachedWaitingChild(ctx, run)
			if err != nil {
				return nil, err
			}
		}
		if run.ID != "" && liveStatus(run.Status) && !run.IsWorkspace() {
			runs = append(runs, run)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(runs, func(a, b domain.Run) int {
		if byTime := b.CreatedAt.Compare(a.CreatedAt); byTime != 0 {
			return byTime
		}
		return strings.Compare(a.ID, b.ID)
	})
	return runs, nil
}

func (r *RunsRepo) RequireRunRestartable(runID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		return struct{}{}, r.requireRunRestartable(ctx, runID)
	})
	return err
}

func (r *RunsRepo) requireRunRestartable(ctx context.Context, id string) error {
	commands := r.db.Collection(dispatchCommands)
	snapshots := r.db.Collection(runSnapshots)
	seen := make(map[string]bool)
	for id != "" && !seen[id] {
		seen[id] = true
		filter := bson.D{{Key: "run_id", Value: id}}
		opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
		err := commands.FindOne(ctx, filter, opts).Err()
		if err == nil {
			return runstore.ErrRunDispatchClosed
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
		var parent struct {
			ID *string `bson:"parent_run_id"`
		}
		opts = options.FindOne().SetProjection(bson.D{{Key: "parent_run_id", Value: 1}})
		if err := snapshots.FindOne(ctx, idFilter(id), opts).Decode(&parent); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return nil
			}
			return err
		}
		if parent.ID == nil || seen[*parent.ID] {
			return errors.New("invalid MongoDB run lineage projection")
		}
		id = *parent.ID
	}
	return nil
}

// DeleteRun removes the settled projection. The original command remains
// durable so replay reports a deleted run even after the index is rebuilt.
func (r *RunsRepo) DeleteRun(id string) error {
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		var snapshot runSnapshot
		if err := r.lockRun(ctx, id, nil, &snapshot); err != nil {
			return struct{}{}, err
		}
		switch snapshot.LeaseState.Status {
		case "running", "waiting", "queued":
			return struct{}{}, fmt.Errorf("run %s is %s: cancel it before deleting", id, snapshot.LeaseState.Status)
		}
		active, err := r.activeWorkspaceNodes(ctx, id)
		if err != nil {
			return struct{}{}, err
		}
		if active {
			return struct{}{}, runstore.ErrWorkspaceInUse
		}
		if validFixedBucket(snapshot.AdmissionBucket) {
			busy, err := r.childWorkspaceBusy(ctx, id)
			if err != nil {
				return struct{}{}, err
			}
			if busy {
				return struct{}{}, runstore.ErrWorkspaceInUse
			}
		}
		if snapshot.IssueDeletionID != "" {
			return struct{}{}, runstore.ErrWorkspaceInUse
		}
		return struct{}{}, r.deleteRunProjection(ctx, snapshot)
	})
	return err
}

func (r *RunsRepo) deleteRunProjection(ctx context.Context, snapshot runSnapshot) error {
	if err := r.deleteWorkspaceState(ctx, snapshot); err != nil {
		return err
	}
	for _, collection := range []string{runEntries, artifactChunks} {
		if _, err := r.db.Collection(collection).DeleteMany(ctx, bson.D{{Key: "run_id", Value: snapshot.ID}}); err != nil {
			return err
		}
	}
	if _, err := r.db.Collection(artifactBlobs).DeleteMany(ctx, bson.D{{Key: "_id.run_id", Value: snapshot.ID}}); err != nil {
		return err
	}
	_, err := r.db.Collection(runSnapshots).DeleteOne(ctx, idFilter(snapshot.ID))
	return err
}
