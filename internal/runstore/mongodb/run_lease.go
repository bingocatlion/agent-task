// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type persistedLease struct {
	Owner      string    `bson:"owner"`
	Generation int       `bson:"generation"`
	Until      time.Time `bson:"until"`
}

type runLeaseState struct {
	Status             string         `bson:"status"`
	Lease              persistedLease `bson:"lease"`
	WorkspaceHost      string         `bson:"workspace_host"`
	WorkspaceRoot      string         `bson:"workspace_root"`
	WorkspaceCleanedAt time.Time      `bson:"workspace_cleaned_at"`
	LeaseReadAt        time.Time      `bson:"lease_read_at,omitempty"`
}

func (r *RunsRepo) TryAcquireRunLease(runID, instanceID string, generation int, ttl time.Duration) error {
	if strings.TrimSpace(instanceID) == "" || ttl <= 0 {
		return runstore.ErrRunLeaseLost
	}
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		current, err := r.lockRunLease(ctx, runID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, errors.New("run not found")
		}
		if err != nil {
			return struct{}{}, err
		}
		next, err := runstore.Lease(current.Lease).Acquire(current.Status, instanceID, generation, current.LeaseReadAt, ttl)
		if err != nil {
			return struct{}{}, err
		}
		update := bson.D{{Key: "lease", Value: persistedLease(next)}}
		return struct{}{}, r.updateRunLease(ctx, idFilter(runID), setFields(update))
	})
	return err
}

func (r *RunsRepo) RenewRunLease(runID, instanceID string, generation int, ttl time.Duration) error {
	if strings.TrimSpace(instanceID) == "" || ttl <= 0 {
		return runstore.ErrRunLeaseLost
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	deadline := bson.D{{Key: "$add", Value: bson.A{"$$NOW", max(int64(1), ttl.Milliseconds())}}}
	return r.updateRunLease(ctx, liveLeaseFilter(runID, instanceID, generation),
		mongo.Pipeline{setFields(bson.D{{Key: "lease.until", Value: deadline}})})
}

func (r *RunsRepo) ReleaseRunLease(runID, instanceID string, generation int) error {
	if strings.TrimSpace(instanceID) == "" {
		return runstore.ErrRunLeaseLost
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	return r.updateRunLease(ctx, holderFilter(runID, instanceID, generation),
		setFields(bson.D{{Key: "lease.owner", Value: ""}, {Key: "lease.until", Value: time.Time{}}}))
}

func (r *RunsRepo) BindRunWorkspace(runID, instanceID string, generation int, host, root string) (bool, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (bool, error) {
		current, err := r.lockRunLease(ctx, runID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return false, runstore.ErrRunLeaseLost
		}
		if err != nil {
			return false, err
		}
		if !liveStatus(current.Status) || !runstore.Lease(current.Lease).HeldBy(instanceID, generation, current.LeaseReadAt) {
			return false, runstore.ErrRunLeaseLost
		}
		if strings.TrimSpace(current.WorkspaceRoot) != "" {
			if current.WorkspaceHost == host && current.WorkspaceRoot == root {
				return false, nil
			}
			return false, runstore.ErrRunWorkspaceBound
		}
		err = r.updateRunLease(ctx, idFilter(runID), setFields(workspacePlacement(host, root)))
		return err == nil, err
	})
}

func (r *RunsRepo) RebindRunWorkspace(runID, instanceID string, generation int, host, root string) error {
	if strings.TrimSpace(instanceID) == "" {
		return runstore.ErrRunLeaseLost
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := append(liveLeaseFilter(runID, instanceID, generation), statusIn("running", "waiting"))
	return r.updateRunLease(ctx, filter, setFields(workspacePlacement(host, root)))
}

func (r *RunsRepo) ActivateRunWorkspace(runID, instanceID string, generation int) error {
	if strings.TrimSpace(instanceID) == "" {
		return runstore.ErrRunLeaseLost
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := append(liveLeaseFilter(runID, instanceID, generation), statusIn("running", "waiting"))
	return r.updateRunLease(ctx, filter,
		setFields(bson.D{{Key: "workspace_cleaned_at", Value: time.Time{}}}))
}

// lockRunLease obtains a write conflict boundary on the run and reads
// MongoDB's clock. Lease and workspace mutations use the same document.
func (r *RunsRepo) lockRunLease(ctx context.Context, runID string) (runLeaseState, error) {
	var state runLeaseState
	projection := bson.D{
		{Key: "status", Value: 1}, {Key: "lease", Value: 1}, {Key: "workspace_host", Value: 1},
		{Key: "workspace_root", Value: 1}, {Key: "lease_read_at", Value: 1},
	}
	err := r.lockRun(ctx, runID, projection, &state)
	return state, err
}

func (r *RunsRepo) lockRun(ctx context.Context, runID string, projection bson.D, dest any) error {
	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)
	if projection != nil {
		opts.SetProjection(projection)
	}
	return r.db.Collection(runSnapshots).FindOneAndUpdate(ctx, idFilter(runID),
		mongo.Pipeline{setFields(runLeaseCommandFields())}, opts).Decode(dest)
}

func runLeaseCommandFields() bson.D {
	return bson.D{
		{Key: "lease_read_at", Value: "$$NOW"},
		{Key: "lease_command", Value: bson.NewObjectID()},
	}
}

func (r *RunsRepo) updateRunLease(ctx context.Context, filter bson.D, update any) error {
	updated, err := r.db.Collection(runSnapshots).UpdateOne(ctx, filter, update)
	if err != nil {
		return err
	}
	if updated.MatchedCount != 1 {
		return runstore.ErrRunLeaseLost
	}
	return nil
}

func holderFilter(runID, instanceID string, generation int) bson.D {
	return bson.D{
		{Key: "_id", Value: runID}, {Key: "lease.owner", Value: instanceID}, {Key: "lease.generation", Value: generation},
	}
}

func liveLeaseFilter(runID, instanceID string, generation int) bson.D {
	return append(holderFilter(runID, instanceID, generation),
		bson.E{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$lease.until", "$$NOW"}}}})
}

func workspacePlacement(host, root string) bson.D {
	return bson.D{{Key: "workspace_host", Value: host}, {Key: "workspace_root", Value: root}}
}

func setFields(fields bson.D) bson.D {
	return bson.D{{Key: "$set", Value: fields}}
}
