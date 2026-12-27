// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

var _ runstore.FixedWorkflowMetricsReader = (*ExecutionRunHTTPRepo)(nil)

func (r *ExecutionRunHTTPRepo) FixedWorkflowMetrics(ctx context.Context, projects []string, defs []domain.WorkflowDefinition) ([]domain.WorkflowMetrics, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	a := analyticsreport.NewWorkflowAccumulator(defs, time.Now().UTC())
	if projects == nil {
		if err := r.foldWorkflowScope(ctx, runIndexGlobal, runIndexGlobalShards, a); err != nil {
			return nil, err
		}
	} else {
		seen := make(map[string]bool, len(projects))
		for _, id := range projects {
			if id == "" || seen[id] {
				continue
			}
			seen[id] = true
			if err := r.foldWorkflowScope(ctx, runIndexProjectPrefix+id, runIndexProjectShards, a); err != nil {
				return nil, err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return a.Metrics(), nil
}

// Process one scope at a time, independently of the 250-row list limit.
// Headers omit attempts, rework and node timestamps. Use the authoritative
// graph for one bounded batch and discard it immediately after folding.
func (r *RunsRepo) foldWorkflowScope(ctx context.Context, scope string, shards int, a *analyticsreport.WorkflowAccumulator) error {
	if !r.runIndexEnabled() {
		return errRunIndexUnavailable
	}
	partitions := addRunIndexPartitions(nil, scope, shards)
	for len(partitions) > 0 {
		if err := r.advanceRunIndexMonths(ctx, partitions); err != nil {
			return err
		}
		active := partitions[:0]
		for _, p := range partitions {
			if p.month != 0 {
				active = append(active, p)
			}
		}
		if len(active) == 0 {
			break
		}
		err := r.walkRunIndexMonth(ctx, active, runReadParallelism, func(batch []runIndexCandidate) (int, error) {
			runs, err := r.readIndexedRuns(ctx, batch, 0, r.readCommand, false)
			if err != nil {
				return 0, err
			}
			for _, run := range runs {
				if !run.ExecutionContext.IsEvolutionReplay() {
					a.Add(run)
				}
			}
			return runReadParallelism, nil
		})
		if err != nil {
			return err
		}
		partitions = active
	}
	return ctx.Err()
}
