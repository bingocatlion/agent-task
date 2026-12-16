// SPDX-License-Identifier: GPL-3.0-only

package analyticsreport

import (
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/insightstore"
)

func TestExecutionOverviewAuthorizedSamples(t *testing.T) {
	at := time.Date(2026, 11, 2, 0, 30, 0, 0, time.FixedZone("UTC+8", 8*3600))
	managed := domain.Run{ID: "managed", Status: "succeeded", CreatedAt: at, UpdatedAt: at.Add(12 * time.Hour),
		ExecutionContext: domain.TelemetryContext{IssueID: "issue"}, Timing: &domain.RunTiming{ExecutionMs: 1000, WaitingMs: 300},
		Usage: domain.TokenUsage{InputTokens: 10, TotalTokens: 10, CostStatus: "reported", CostUSD: 2}}
	conversation := domain.Run{ID: "chat", Kind: domain.RunKindWorkspace, CreatedAt: at,
		ExecutionContext: domain.TelemetryContext{IssueID: "issue", ProjectID: "p"}, Usage: domain.TokenUsage{TotalTokens: 7, CostStatus: "reported"}}
	hidden, early, personal := managed, managed, conversation
	hidden.ID, hidden.ExecutionContext.ProjectID = "hidden", "other"
	early.ID, early.CreatedAt = "early", at.Add(-time.Second)
	personal.ID, personal.ExecutionContext.ProjectID = "private", ""
	zeroCost, zeroDuration := 0.0, int64(0)
	row := insightstore.Execution{ID: "bill", ProjectID: "p", SourceID: "observations", UserID: 42,
		Value: domain.InsightExecution{Status: "succeeded", StartedAt: at.Add(-time.Hour), FinishedAt: at,
			Usage: []domain.InsightUsage{{InputTokens: 15, OutputTokens: 3, CacheReadTokens: 5, CostUSD: &zeroCost, CostStatus: "reported"}}}}
	measured, foreign, late := row, row, row
	measured.ID, measured.Value.ExecutionDurationMs = "measured", &zeroDuration
	measured.Value.Usage = []domain.InsightUsage{{Model: "unpriced", InputTokens: 10, CostStatus: "unknown"}}
	foreign.ID, foreign.ProjectID = "foreign", "other"
	late.ID, late.Value.FinishedAt = "late", at.Add(time.Second)
	input := BusinessDeliveryInput{
		Filter:   domain.AnalyticsFilter{ProjectIDs: []string{"p", "empty"}, From: at, To: at, TimeZone: "Asia/Shanghai"},
		Projects: []domain.Project{{ID: "p", BusinessDomainID: "d"}, {ID: "empty"}, {ID: "other"}},
		Domains:  []domain.BusinessDomain{{ID: "d"}},
		Evidence: DeliveryEvidence{Issues: []domain.Issue{{ID: "issue", ProjectID: "p", Status: "doing"}, {ID: "hidden", ProjectID: "other"}},
			Runs:   []domain.Run{managed, conversation, hidden, early, personal},
			States: []domain.MRDeliveryState{{IssueID: "issue", State: "merged", MergedAt: at}, {IssueID: "issue", State: "merged"}, {IssueID: "hidden", State: "merged", MergedAt: at}}},
		External: []insightstore.Execution{row, measured, foreign, late},
	}
	var out domain.BusinessDomainReport
	if err := input.PopulateDelivery(&out); err != nil {
		t.Fatal(err)
	}
	s := out.Summary
	if s.TotalRuns != 3 || s.ExternalRuns != 2 || s.QualityRuns != 1 || s.FirstPassRate != 100 || s.TotalTokens != 45 || s.ConversationWorkspaces != 1 || s.ConversationIssues != 1 || s.UniqueIssues != 1 || s.InProgressIssues != 1 || s.MergedMRs != 1 || s.MergedMRsMissingTime != 1 {
		t.Fatalf("scoped samples %+v", s)
	}
	if s.ExecutionAverageDurationMs != 500 || s.ExecutionP50DurationMs != 0 || s.ExecutionP95DurationMs != 1000 || s.WaitAverageDurationMs != 300 || s.CostUnknownRuns != 1 || s.CostCoveragePct != 75 || s.TotalCostCNY != 2*domain.AnalyticsUSDToCNY {
		t.Fatalf("duration and cost coverage %+v", s)
	}
	if len(out.Trend) != 2 || out.Trend[0].Date != "2026-11-01" || out.Trend[0].Runs != 2 || out.Trend[0].Tokens != 35 || out.Trend[0].MergedMRs != 1 || out.Trend[1].Date != "2026-11-02" || out.Trend[1].Runs != 1 || out.Trend[1].CostCNY != s.TotalCostCNY {
		t.Fatalf("UTC completion buckets %+v", out.Trend)
	}
	if len(out.Projects) != 2 || out.Projects[0].Tokens != 45 || out.Projects[0].CostKnown || !out.Projects[1].CostKnown || len(out.BusinessDomains) != 2 || out.BusinessDomains[0].Tokens != 45 || out.BusinessDomains[0].CostKnown || out.BusinessDomains[0].CostCNY != s.TotalCostCNY {
		t.Fatalf("project usage %+v", out)
	}
}

func TestExecutionOverviewRequiresScopedExternalSelection(t *testing.T) {
	input := BusinessDeliveryInput{Filter: domain.AnalyticsFilter{ProjectIDs: []string{"p"}}, Projects: []domain.Project{{ID: "p"}}}
	var out domain.BusinessDomainReport
	if err := input.PopulateDelivery(&out); err != nil || !out.GeneratedAt.IsZero() || out.Projects[0].CostKnown {
		t.Fatalf("missing external capability %+v %v", out, err)
	}
	input.External = []insightstore.Execution{}
	if err := input.PopulateDelivery(&out); err != nil || out.GeneratedAt.IsZero() || !out.Projects[0].CostKnown {
		t.Fatalf("empty external selection %+v %v", out, err)
	}
	input.Filter.ProjectIDs = nil
	if err := input.PopulateDelivery(&out); err == nil {
		t.Fatal("unrestricted overview")
	}
}
