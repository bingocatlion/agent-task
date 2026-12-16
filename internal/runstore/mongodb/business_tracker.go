// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func metricWorkflow(w domain.WorkflowDefinition) domain.WorkflowDefinition {
	out := domain.WorkflowDefinition{ID: w.ID, Name: w.Name, MetricCategory: w.MetricCategory, SOPLane: domain.InferSOPLane(w)}
	for _, n := range w.Nodes {
		out.Nodes = append(out.Nodes, domain.WorkflowNode{ID: n.ID, Name: n.Name, Type: n.Type, MetricStage: n.MetricStage})
	}
	return out
}

// businessTracker runs in the caller's authorized transaction. The tracker
// selects by creation time independently of the completion-window evidence.
// Never persist missing MR observations or use the global unscoped catalog.
func (r *DeliveryRepo) businessTracker(ctx context.Context, filter domain.AnalyticsFilter, history businessRunEvidence, issues []domain.Issue, states []domain.MRDeliveryState, cached map[string][]domain.DeliveryMR, verified analyticsreport.VerifiedDeliveryAttribution) (*analyticsreport.DeliveryTracker, error) {
	byID := make(map[string]domain.Issue, len(issues))
	for _, issue := range issues {
		byID[issue.ID] = issue
	}
	defs := map[string]domain.WorkflowDefinition{}
	texts := map[string]string{}
	var attempts []domain.Run
	workflows := WorkflowsRepo{db: r.db}
	runs := RunsRepo{db: r.db}
	for _, run := range history.runs {
		id := strings.TrimSpace(run.ExecutionContext.IssueID)
		issue, visible := byID[id]
		if !visible || domain.RunProjectID(run, issue.ProjectID) != issue.ProjectID || !analyticsreport.RunInWindow(run, filter) {
			continue
		}
		run.WorkflowSnapshot = history.frozen[run.ID]
		wf := run.WorkflowSnapshot
		if _, ok := defs[run.WorkflowID]; !ok && run.WorkflowID != "" && (wf.ID == "" || strings.TrimSpace(wf.MetricCategory) == "") {
			doc, err := workflows.resolveWorkflowDoc(ctx, run.WorkflowID)
			var fallback domain.WorkflowDefinition
			if err == nil {
				fallback, err = doc.definition()
			}
			if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
				return nil, err
			}
			defs[run.WorkflowID] = metricWorkflow(fallback)
		}
		if !run.IsWorkspace() && run.ArtifactCount > 0 {
			refs, ok := cached[run.ID]
			if !ok {
				var err error
				refs, err = runs.businessDeliveryRefs(ctx, run)
				if err != nil {
					return nil, err
				}
			}
			urls := make([]string, 0, len(refs))
			for _, ref := range refs {
				urls = append(urls, ref.URL)
			}
			texts[run.ID] = strings.Join(urls, "\n")
		}
		attempts = append(attempts, analyticsreport.PricedRun(run))
	}
	items, refs := analyticsreport.BuildDeliveries(time.Now().UTC(), attempts, defs, byID, texts, nil)
	observations := make(map[domain.MRDeliveryKey]domain.MRDeliveryState, len(states))
	for _, st := range states {
		observations[domain.MRDeliveryKey{Project: st.MRProject, IID: st.MRIID}] = st
	}
	branches := map[string][]domain.Repository{}
	if len(items) > 0 && len(states) > 0 {
		for batch := range slices.Chunk(filter.ProjectIDs, projectReadBatchSize) {
			opts := options.Find().SetSort(bson.D{{Key: "project_id", Value: 1}, {Key: "name", Value: 1}, {Key: "_id", Value: 1}})
			cursor, err := r.db.Collection(repositoryEntries).Find(ctx, bson.M{"project_id": bson.M{"$in": batch}}, opts)
			if err != nil {
				return nil, err
			}
			var docs []repositoryDoc
			if err := cursor.All(ctx, &docs); err != nil {
				return nil, err
			}
			for _, doc := range docs {
				repo, err := doc.definition()
				if err != nil {
					return nil, err
				}
				branches[doc.ProjectID] = append(branches[doc.ProjectID], domain.Repository{GongfengProjectID: repo.GongfengProjectID, DefaultBranch: repo.DefaultBranch, IntegrateBranch: repo.IntegrateBranch})
			}
		}
	}
	analyticsreport.ApplyIssueMRDeliveryStates(items, refs, byID, observations, branches)
	return analyticsreport.SummarizeTracker(items, refs, observations, verified), nil
}
