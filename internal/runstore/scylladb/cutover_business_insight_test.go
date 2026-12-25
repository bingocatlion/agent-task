// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/insightstore"
)

func TestCutoverInsightUsesBothSourceIdentityKeys(t *testing.T) {
	started := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	archiveRow := insightstore.Execution{SourceID: "original-source", ProjectID: "project",
		Value: domain.InsightExecution{Type: "workflow_execution", ID: "record", ExternalExecutionID: "external",
			Workflow: domain.InsightWorkflow{ID: "workflow"}, Status: "succeeded", StartedAt: started, FinishedAt: started.Add(time.Minute),
			Usage: []domain.InsightUsage{{Provider: "fixture", Model: "test", InputTokens: 3}}}}
	archiveRow.ID = insightHistoricalExecutionID(archiveRow.SourceID, archiveRow.Value.ID)
	archive := cutoverInsightArchive{
		records:    map[string]insightstore.Execution{archiveRow.ID: archiveRow},
		executions: map[string]string{insightHistoricalExecutionID(archiveRow.SourceID, archiveRow.Value.ExternalExecutionID): archiveRow.ID},
	}
	for _, tc := range []struct {
		name    string
		change  func(*insightstore.Execution)
		overlap bool
		invalid bool
	}{
		{name: "exact source replay", change: func(r *insightstore.Execution) { r.Value.Workflow.Name = "display name" }, overlap: true},
		{name: "independent source", change: func(r *insightstore.Execution) { r.SourceID = "new-source" }},
		{name: "different record", change: func(r *insightstore.Execution) { r.Value.ID = "new-record" }, invalid: true},
		{name: "different external id", change: func(r *insightstore.Execution) { r.Value.ExternalExecutionID = "other" }, invalid: true},
		{name: "different project", change: func(r *insightstore.Execution) { r.ProjectID = "other" }, invalid: true},
		{name: "different facts", change: func(r *insightstore.Execution) { r.Value.Status = "failed" }, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := archiveRow
			tc.change(&row)
			row.ID = insightHistoricalExecutionID(row.SourceID, row.Value.ID)
			found, err := archive.overlap(row)
			if found != tc.overlap || (err != nil) != tc.invalid || tc.invalid && !errors.Is(err, errBusinessInsightUnavailable) {
				t.Fatalf("overlap=%t err=%v", found, err)
			}
		})
	}
}
