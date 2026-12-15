// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// IssueDispatchRuns returns original runs in the authorized issue scope. A
// project move cannot expose history with a different frozen project.
func (r *FixedTargetLifecycle) IssueDispatchRuns(ctx context.Context, issueID, projectID string) ([]domain.Run, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) ([]domain.Run, error) {
		issues := IssuesRepo{db: r.db}
		if _, err := issues.issueContentHeader(ctx, issueID, &projectID); err != nil {
			return nil, err
		}
		filter := bson.D{
			{Key: "access.issue_id", Value: issueID},
			{Key: "parent_run_id", Value: ""},
			{Key: "project_id", Value: bson.D{{Key: "$in", Value: bson.A{projectID, ""}}}},
		}
		rows, err := r.db.Collection(runSnapshots).Find(ctx, filter)
		if err != nil {
			return nil, err
		}
		defer rows.Close(ctx)
		runs := make([]domain.Run, 0)
		nodeCounts := make(map[string]int)
		for rows.Next(ctx) {
			var doc runSnapshot
			if err := rows.Decode(&doc); err != nil {
				return nil, err
			}
			run, err := doc.decodeHeader()
			if err != nil {
				return nil, err
			}
			if run.ExecutionContext.IssueID == issueID && run.ExecutionContext.ParentRunID == "" && !run.IsWorkspace() {
				runs = append(runs, run)
				nodeCounts[run.ID] = doc.NodeCount
			}
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		now := time.Now().UTC()
		for batch := range slices.Chunk(runs, projectReadBatchSize) {
			if err := setIssueRunTimings(ctx, r.db.Collection(runEntries), batch, nodeCounts, now); err != nil {
				return nil, err
			}
		}
		slices.SortFunc(runs, func(a, b domain.Run) int {
			if order := b.CreatedAt.Compare(a.CreatedAt); order != 0 {
				return order
			}
			return cmp.Compare(b.ID, a.ID)
		})
		return runs, nil
	})
}

// setIssueRunTimings receives only authorized top-level headers. Keep the
// evidence local to this batch, including the node fallback for legacy runs.
func setIssueRunTimings(ctx context.Context, entries *mongo.Collection, runs []domain.Run, nodeCounts map[string]int, now time.Time) error {
	ids := make([]string, len(runs))
	for i := range runs {
		ids[i] = runs[i].ID
	}
	events, err := readRunTimingEventsByRun(ctx, entries, ids)
	if err != nil {
		return err
	}
	legacy := make(map[string]*domain.Run)
	var legacyIDs []string
	for i := range runs {
		run := &runs[i]
		// Match ComputeRunTiming: a start without a node cannot open an interval.
		if nodeCounts[run.ID] > 0 && !slices.ContainsFunc(events[run.ID], func(e domain.RunEvent) bool {
			return e.Type == "node.started" && e.NodeID != ""
		}) {
			run.Nodes = make(map[string]*domain.NodeRun)
			legacy[run.ID] = run
			legacyIDs = append(legacyIDs, run.ID)
		}
	}
	if len(legacyIDs) > 0 {
		if err := readIssueTimingNodes(ctx, entries, legacyIDs, legacy); err != nil {
			return err
		}
	}
	for i := range runs {
		run := &runs[i]
		if legacy[run.ID] != nil && len(run.Nodes) != nodeCounts[run.ID] {
			return fmt.Errorf("incomplete MongoDB timing nodes for run %q", run.ID)
		}
		timing := domain.ComputeRunTiming(*run, events[run.ID], now)
		run.Timing = &timing
		run.Nodes = nil
	}
	return nil
}

func readIssueTimingNodes(ctx context.Context, entries *mongo.Collection, ids []string, runs map[string]*domain.Run) error {
	filter := bson.D{
		{Key: "run_id", Value: bson.D{{Key: "$in", Value: ids}}},
		{Key: "kind", Value: nodeEntry},
	}
	opts := options.Find().SetSort(bson.D{{Key: "run_id", Value: 1}, {Key: "position", Value: 1}}).
		SetBatchSize(maxTimelinePageSize).
		SetProjection(bson.D{
			{Key: "_id", Value: 0}, {Key: "run_id", Value: 1}, {Key: "kind", Value: 1},
			{Key: "position", Value: 1}, {Key: "key", Value: 1}, {Key: "payload", Value: "$stream_node"},
		})
	rows, err := entries.Find(ctx, filter, opts)
	if err != nil {
		return err
	}
	defer rows.Close(ctx)
	for rows.Next(ctx) {
		var row runEntry
		if err := rows.Decode(&row); err != nil {
			return err
		}
		if err := decodeEntry(runs[row.RunID], row); err != nil {
			return err
		}
	}
	return rows.Err()
}
