package repo

import (
	"context"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/domain"
	"agentflow/internal/insightstore"
)

// analyticsInsightRuns projects external facts only in memory so existing
// aggregation uses one arithmetic path. These values are never persisted as
// Runs or handed to the engine, delivery, leases, or recovery.
func (r *AnalyticsRepo) analyticsInsightRuns(filter domain.AnalyticsFilter) ([]domain.Run, map[string]insightstore.Execution, error) {
	if filter.Origin == "internal" || filter.RequirementsOnly || filter.IssueSource != "" {
		return nil, nil, nil
	}
	rows, err := r.insights.InsightExecutions(context.Background(), filter)
	if err != nil {
		return nil, nil, err
	}
	runs, metadata := analyticsreport.ProjectInsights(rows, filter)
	return runs, metadata, nil
}

func accumulateInsightModels(models map[string]*analyticsAccumulator, v domain.InsightExecution) {
	for _, u := range v.Usage {
		usage := analyticsreport.PricedInsightUsage(u)
		// A workflow's terminal status does not establish individual model success.
		accumulateNode(models, u.Model, u.Model, &domain.NodeRun{Model: u.Model, Usage: usage}, 0, false)
		models[u.Model].item.QualityUnknownRuns++
	}
}
