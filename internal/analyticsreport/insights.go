// SPDX-License-Identifier: GPL-3.0-only

package analyticsreport

import (
	"agentflow/internal/domain"
	"agentflow/internal/insightstore"
)

// ProjectInsights converts scoped observations into transient analytics samples.
// These rows never participate in managed execution, delivery or recovery.
func ProjectInsights(rows []insightstore.Execution, filter domain.AnalyticsFilter) ([]domain.Run, map[string]insightstore.Execution) {
	metadata := make(map[string]insightstore.Execution, len(rows))
	runs := []domain.Run{}
	for _, row := range rows {
		v := row.Value
		workflowID := "external:" + row.SourceID + ":" + v.Workflow.ID
		if filter.WorkflowID != "" && filter.WorkflowID != workflowID {
			continue
		}
		run := domain.Run{ID: "external:" + row.ID, WorkflowID: workflowID, WorkflowSnapshot: domain.WorkflowDefinition{ID: workflowID, Name: v.Workflow.Name}, Status: v.Status, CreatedAt: v.StartedAt, UpdatedAt: v.FinishedAt, ExecutionContext: domain.TelemetryContext{ProjectID: row.ProjectID, ResponsibleUserID: row.UserID}, Usage: domain.TokenUsage{CostStatus: "reported"}}
		for _, u := range v.Usage {
			priced := PricedInsightUsage(u)
			run.Usage.InputTokens += u.InputTokens
			run.Usage.OutputTokens += u.OutputTokens
			run.Usage.CacheReadTokens += u.CacheReadTokens
			run.Usage.CacheWriteTokens += u.CacheWriteTokens
			run.Usage.ReasoningTokens += u.ReasoningTokens
			run.Usage.CostUSD += priced.CostUSD
			if priced.CostStatus == "unknown" {
				run.Usage.CostStatus = "unknown"
			} else if priced.CostStatus == "estimated" && run.Usage.CostStatus != "unknown" {
				run.Usage.CostStatus = "estimated"
			}
		}
		run.Usage.TotalTokens = run.Usage.InputTokens + run.Usage.OutputTokens
		metadata[run.ID] = row
		runs = append(runs, run)
	}
	return runs, metadata
}
