// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const businessRunHistoryIndex = "execution_project_run_history"

type businessRunEvidence struct {
	tracker *domain.AnalyticsFilter
	frozen  map[string]domain.WorkflowDefinition
	runs    []domain.Run
	events  map[string][]domain.RunEvent
}

// BusinessRunEvidence reads complete attempt histories for already authorized
// projects. A completion window is applied later, never to the input attempts.
// Neither nil nor an empty selection grants platform-wide authority.
func (r *RunsRepo) BusinessRunEvidence(ctx context.Context, projectIDs []string) ([]domain.Run, map[string][]domain.RunEvent, error) {
	if len(projectIDs) == 0 {
		return []domain.Run{}, map[string][]domain.RunEvent{}, nil
	}
	ids := slices.Clone(projectIDs)
	for _, id := range ids {
		if id == "" || id != strings.TrimSpace(id) {
			return nil, nil, fmt.Errorf("invalid business report project scope")
		}
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	data, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (businessRunEvidence, error) {
		return r.readBusinessRunEvidence(ctx, ids, nil)
	})
	return data.runs, data.events, err
}

func (r *RunsRepo) readBusinessRunEvidence(ctx context.Context, projects []string, tracker *domain.AnalyticsFilter) (businessRunEvidence, error) {
	out := businessRunEvidence{runs: []domain.Run{}, tracker: tracker, frozen: map[string]domain.WorkflowDefinition{}}
	counts := map[string]int{}
	for batch := range slices.Chunk(projects, projectReadBatchSize) {
		scope := bson.D{{Key: "project_id", Value: bson.D{{Key: "$in", Value: batch}}}}
		if err := r.appendBusinessRuns(ctx, scope, &out, counts); err != nil {
			return businessRunEvidence{}, err
		}
		// Only unstamped non-personal runs may inherit an issue's current
		// project. Read only issue IDs, using the existing project index.
		opts := options.Find().SetHint("execution_issue_project_number").SetProjection(bson.D{{Key: "_id", Value: 1}})
		cursor, err := r.db.Collection(issueEntries).Find(ctx, scope, opts)
		if err != nil {
			return businessRunEvidence{}, err
		}
		var issues []struct {
			ID string `bson:"_id"`
		}
		if err := cursor.All(ctx, &issues); err != nil {
			return businessRunEvidence{}, err
		}
		for group := range slices.Chunk(issues, projectReadBatchSize) {
			ids := make([]string, len(group))
			for i, issue := range group {
				if strings.TrimSpace(issue.ID) == "" {
					return businessRunEvidence{}, fmt.Errorf("invalid business report issue ID")
				}
				ids[i] = issue.ID
			}
			// Match missing/null too so a damaged v7 access projection fails
			// validation instead of silently becoming a legacy empty stamp.
			filter := bson.D{
				{Key: "project_id", Value: bson.D{{Key: "$in", Value: bson.A{"", nil}}}},
				{Key: "access.issue_id", Value: bson.D{{Key: "$in", Value: ids}}},
			}
			if err := r.appendBusinessRuns(ctx, filter, &out, counts); err != nil {
				return businessRunEvidence{}, err
			}
		}
	}
	slices.SortFunc(out.runs, func(a, b domain.Run) int {
		if order := b.CreatedAt.Compare(a.CreatedAt); order != 0 {
			return order
		}
		return cmp.Compare(b.ID, a.ID)
	})
	ids := make([]string, len(out.runs))
	for i := range out.runs {
		ids[i] = out.runs[i].ID
	}
	entries := r.db.Collection(runEntries)
	events, err := readRunTimingEventsByRun(ctx, entries, ids)
	if err != nil {
		return businessRunEvidence{}, err
	}
	out.events = events
	now := time.Now().UTC()
	for batch := range slices.Chunk(out.runs, projectReadBatchSize) {
		nodes := make(map[string]*domain.Run, len(batch))
		runIDs := make([]string, len(batch))
		for i := range batch {
			run := &batch[i]
			runIDs[i], nodes[run.ID] = run.ID, run
			run.Nodes = make(map[string]*domain.NodeRun)
		}
		// Child links and historical node fallback are needed even when the
		// current attempt has complete timing events.
		if err := readIssueTimingNodes(ctx, entries, runIDs, nodes); err != nil {
			return businessRunEvidence{}, err
		}
		for i := range batch {
			run := &batch[i]
			if len(run.Nodes) != counts[run.ID] {
				return businessRunEvidence{}, fmt.Errorf("incomplete business report nodes for %q", run.ID)
			}
			for id, n := range run.Nodes {
				if n == nil || n.NodeID != id {
					return businessRunEvidence{}, fmt.Errorf("invalid business report node for %q", run.ID)
				}
				run.Nodes[id] = &domain.NodeRun{NodeID: id, Status: n.Status, Attempt: n.Attempt, ReworkCount: n.ReworkCount,
					Provider: n.Provider, Model: n.Model, Usage: n.Usage, ToolCalls: n.ToolCalls,
					ChildRunID: n.ChildRunID, StartedAt: n.StartedAt, FinishedAt: n.FinishedAt}
			}
			timing := domain.ComputeRunTiming(*run, events[run.ID], now)
			run.Timing = &timing
		}
	}
	return out, nil
}

func (r *RunsRepo) appendBusinessRuns(ctx context.Context, filter bson.D, out *businessRunEvidence, counts map[string]int) error {
	projection := append(runAccessProjection(), bson.E{Key: "parent_run_id", Value: 1}, bson.E{Key: "payload", Value: 1},
		bson.E{Key: "node_count", Value: 1}, bson.E{Key: "artifact_count", Value: 1}, bson.E{Key: "status", Value: 1},
		bson.E{Key: "admission_state", Value: 1}, bson.E{Key: "control", Value: 1})
	opts := options.Find().SetHint(businessRunHistoryIndex).SetProjection(projection).SetBatchSize(projectReadBatchSize)
	cursor, err := r.db.Collection(runSnapshots).Find(ctx, filter, opts)
	if err != nil {
		return err
	}
	defer cursor.Close(ctx)
	for cursor.Next(ctx) {
		var doc runSnapshot
		if err := cursor.Decode(&doc); err != nil {
			return err
		}
		var scope runAccessDoc
		if err := bson.Unmarshal(cursor.Current, &scope); err != nil {
			return err
		}
		if _, _, err := scope.access(); err != nil {
			return err
		}
		run, err := doc.decodeHeader()
		if err != nil {
			return err
		}
		ec := run.ExecutionContext
		if run.ID == "" || doc.ParentRunID != ec.ParentRunID || doc.NodeCount < 0 || doc.ArtifactCount < 0 ||
			*doc.Access != *accessFieldsForRun(run.Kind, ec.IssueID, ec.ResponsibleUserID) {
			return fmt.Errorf("inconsistent business report header for %q", run.ID)
		}
		if run.IsPersonalWorkspace() || ec.IsEvolutionReplay() {
			continue
		}
		counts[run.ID] = doc.NodeCount
		// Preserve only the frozen fields used to match MR artifacts to repositories.
		var repos []domain.RepositoryContext
		for _, rc := range run.RepositoryContexts() {
			repos = append(repos, domain.RepositoryContext{RepositoryID: rc.RepositoryID, GongfengProjectID: rc.GongfengProjectID, AlignOnly: rc.AlignOnly})
		}
		wf := run.WorkflowSnapshot
		// Keep metric bindings private to the report transaction. No prompts,
		// model configurations or workflow graph escape via BusinessRunEvidence.
		if out.tracker != nil && ec.IssueID != "" && analyticsreport.RunInWindow(run, *out.tracker) {
			out.frozen[run.ID] = analyticsreport.MetricWorkflow(wf)
		}
		out.runs = append(out.runs, domain.Run{
			ID: run.ID, Kind: run.Kind, Repositories: repos, WorkflowID: run.WorkflowID, Status: run.Status, Usage: run.Usage,
			ToolCalls: run.ToolCalls, ArtifactCount: doc.ArtifactCount, TelemetrySequence: run.TelemetrySequence,
			LogSequence: run.LogSequence, CreatedAt: run.CreatedAt, UpdatedAt: run.UpdatedAt,
			WorkflowSnapshot: domain.WorkflowDefinition{ID: wf.ID, Name: wf.Name, Version: wf.Version,
				CollaborationMode: wf.CollaborationMode, Status: wf.Status, PublishedRevision: wf.PublishedRevision},
			ExecutionContext: domain.TelemetryContext{ProjectID: ec.ProjectID, IssueID: ec.IssueID, ParentRunID: ec.ParentRunID,
				ResponsibleUserID: ec.ResponsibleUserID, TaskID: ec.TaskID, ExecutionMode: ec.ExecutionMode, ExecutionPool: ec.ExecutionPool},
		})
	}
	return cursor.Err()
}
