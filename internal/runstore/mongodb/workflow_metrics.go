// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"fmt"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var _ runstore.FixedWorkflowMetricsReader = (*RunsRepo)(nil)

const workflowMetricsBatchSize = 32

type workflowMetricRun struct {
	run       domain.Run
	nodeCount int
}

// Read the scoped headers and node rows in one snapshot so a concurrent
// checkpoint or deletion cannot mix different versions of the same run.
func (r *RunsRepo) FixedWorkflowMetrics(ctx context.Context, projects []string, defs []domain.WorkflowDefinition) ([]domain.WorkflowMetrics, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	if projects != nil && len(projects) == 0 {
		return analyticsreport.NewWorkflowAccumulator(defs, now).Metrics(), nil
	}
	filter := bson.D{}
	if projects != nil {
		filter = bson.D{{Key: "project_id", Value: bson.D{{Key: "$in", Value: projects}}}}
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) ([]domain.WorkflowMetrics, error) {
		a := analyticsreport.NewWorkflowAccumulator(defs, now)
		rows, err := r.db.Collection(runSnapshots).Find(ctx, filter, options.Find().SetBatchSize(workflowMetricsBatchSize))
		if err != nil {
			return nil, err
		}
		defer rows.Close(ctx)
		batch := make(map[string]*workflowMetricRun, workflowMetricsBatchSize)
		for rows.Next(ctx) {
			var snapshot runSnapshot
			if err := rows.Decode(&snapshot); err != nil {
				return nil, err
			}
			run, err := snapshot.decodeHeader()
			if err != nil {
				return nil, err
			}
			if run.ExecutionContext.IsEvolutionReplay() {
				continue
			}
			run.ArtifactCount = snapshot.ArtifactCount
			if snapshot.HasNodeMap {
				run.Nodes = make(map[string]*domain.NodeRun)
			}
			batch[run.ID] = &workflowMetricRun{run: run, nodeCount: snapshot.NodeCount}
			if len(batch) == workflowMetricsBatchSize {
				if err := r.foldWorkflowMetricsBatch(ctx, batch, a); err != nil {
					return nil, err
				}
				clear(batch)
			}
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		if err := r.foldWorkflowMetricsBatch(ctx, batch, a); err != nil {
			return nil, err
		}
		return a.Metrics(), ctx.Err()
	})
}

func (r *RunsRepo) foldWorkflowMetricsBatch(ctx context.Context, batch map[string]*workflowMetricRun, a *analyticsreport.WorkflowAccumulator) error {
	if len(batch) == 0 {
		return nil
	}
	ids := make([]string, 0, len(batch))
	for id := range batch {
		ids = append(ids, id)
	}
	filter := bson.D{{Key: "run_id", Value: bson.D{{Key: "$in", Value: ids}}}, {Key: "kind", Value: nodeEntry}}
	projection := bson.D{{Key: "run_id", Value: 1}, {Key: "kind", Value: 1}, {Key: "position", Value: 1},
		{Key: "key", Value: 1}, {Key: "payload", Value: 1}}
	order := bson.D{{Key: "run_id", Value: 1}, {Key: "position", Value: 1}}
	rows, err := r.db.Collection(runEntries).Find(ctx, filter, options.Find().SetProjection(projection).SetSort(order))
	if err != nil {
		return err
	}
	defer rows.Close(ctx)
	for rows.Next(ctx) {
		var entry runEntry
		if err := rows.Decode(&entry); err != nil {
			return err
		}
		sample := batch[entry.RunID]
		if sample == nil {
			return fmt.Errorf("unexpected MongoDB workflow node projection for run %q", entry.RunID)
		}
		if err := decodeEntry(&sample.run, entry); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, sample := range batch {
		if len(sample.run.Nodes) != sample.nodeCount {
			return fmt.Errorf("incomplete MongoDB workflow node projection for run %q", sample.run.ID)
		}
		for id, node := range sample.run.Nodes {
			if node == nil {
				delete(sample.run.Nodes, id)
			}
		}
		a.Add(sample.run)
	}
	return nil
}
