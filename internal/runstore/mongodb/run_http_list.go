// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var _ runstore.FixedHTTPQueries = (*RunsRepo)(nil)

const fixedRunListLimit = 250

func (r *RunsRepo) ListExecutionRunHeaders(ctx context.Context, projects []string, responsibleID int64) ([]domain.Run, error) {
	out := make([]domain.Run, 0)
	if projects != nil && len(projects) == 0 {
		return out, nil
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	filter := bson.D{}
	if projects != nil {
		filter = append(filter, bson.E{Key: "project_id", Value: bson.D{{Key: "$in", Value: projects}}})
	}
	if responsibleID > 0 {
		filter = append(filter, bson.E{Key: "access.responsible_user_id", Value: responsibleID})
	}
	// Fixed dispatch IDs are generated from the UNIX nanosecond clock.
	opts := options.Find().SetSort(bson.D{{Key: "_id", Value: -1}}).SetLimit(fixedRunListLimit)
	rows, err := r.db.Collection(runSnapshots).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer rows.Close(ctx)
	for rows.Next(ctx) {
		var snapshot runSnapshot
		if err := rows.Decode(&snapshot); err != nil {
			return nil, err
		}
		run, err := snapshot.decodeHeader()
		if err != nil {
			return nil, err
		}
		out = append(out, run)
	}
	return out, rows.Err()
}

func (r *RunsRepo) FixedRunnerLoads(ctx context.Context, runnerIDs []string) (map[string]domain.RunnerLoad, error) {
	loads := make(map[string]domain.RunnerLoad, len(runnerIDs))
	if len(runnerIDs) == 0 {
		return loads, nil
	}
	buckets := make([]string, 0, len(runnerIDs)+1)
	buckets = append(buckets, runstore.PlatformAdmissionBucketKey)
	for _, id := range runnerIDs {
		loads[id] = domain.RunnerLoad{}
		buckets = append(buckets, runstore.RunnerAdmissionBucketKey(id))
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	filter := bson.D{
		{Key: "admission_bucket", Value: bson.D{{Key: "$in", Value: buckets}}},
		{Key: "admission_state", Value: bson.D{{Key: "$in", Value: bson.A{"held", "queued"}}}},
	}
	err := r.walkWorkspaceRuns(ctx, filter, func(run domain.Run) {
		id := run.ExecutionContext.ExecutionRunnerID
		load, requested := loads[id]
		if !requested {
			return
		}
		if run.AdmissionState == "held" {
			load.OccupiedRuns++
			if run.Status == "running" {
				load.RunningRuns++
			}
		} else if run.AdmissionState == "queued" {
			load.QueuedRuns++
		}
		loads[id] = load
	})
	return loads, err
}
