package analyticsreport

import (
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestBusinessExecutionDuration(t *testing.T) {
	base := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	at := func(minutes int) time.Time { return base.Add(time.Duration(minutes) * time.Minute) }
	run := func(id string, start, end int) domain.Run {
		return domain.Run{ID: id, CreatedAt: base, UpdatedAt: at(1440), Status: "succeeded", Nodes: map[string]*domain.NodeRun{"work": {StartedAt: at(start), FinishedAt: at(end)}}}
	}
	parent := run("parent", 0, 1440)
	parent.Nodes["work"].ChildRunID = "child"
	child := run("child", 10, 300)
	child.ExecutionContext.ParentRunID = parent.ID
	childEvents := []domain.RunEvent{
		{NodeID: "work", Type: "node.started", Timestamp: at(10)},
		{NodeID: "work", Type: "gate.waiting", Timestamp: at(12)},
		{NodeID: "work", Type: "node.started", Timestamp: at(250)},
		{NodeID: "work", Type: "node.succeeded", Timestamp: at(253)},
		{Type: "run.succeeded", Timestamp: at(300)},
	}
	spans := func(runs ...domain.Run) map[string][]domain.RunEvent {
		out := map[string][]domain.RunEvent{}
		for _, r := range runs {
			node := r.Nodes["work"]
			out[r.ID] = []domain.RunEvent{{NodeID: "work", Type: "node.started", Timestamp: node.StartedAt}, {NodeID: "work", Type: "node.succeeded", Timestamp: node.FinishedAt}, {Type: "run.succeeded", Timestamp: r.UpdatedAt}}
		}
		return out
	}
	for _, tc := range []struct {
		name   string
		runs   []domain.Run
		events map[string][]domain.RunEvent
		want   int64
		known  bool
	}{
		{"parallel attempts", []domain.Run{run("a", 10, 30), run("b", 20, 40)}, spans(run("a", 10, 30), run("b", 20, 40)), 30, true},
		{"retries with a wait", []domain.Run{child}, map[string][]domain.RunEvent{"child": childEvents}, 5, true},
		{"nested LOOP wait excluded", []domain.Run{parent, child}, map[string][]domain.RunEvent{"child": childEvents}, 5, true},
		{"clip to completion", []domain.Run{run("a", 1430, 1450)}, spans(run("a", 1430, 1450)), 10, true},
		{"observed zero", []domain.Run{run("zero", 10, 10)}, spans(run("zero", 10, 10)), 0, true},
		{"legacy node rows only", []domain.Run{run("legacy", 10, 1000)}, nil, 0, false},
		{"missing records", []domain.Run{{ID: "missing", CreatedAt: base}}, nil, 0, false},
		{"partially missing attempts", []domain.Run{run("a", 10, 20), {ID: "missing", CreatedAt: base}}, spans(run("a", 10, 20)), 0, false},
		{"missing child", []domain.Run{parent}, nil, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := businessExecutionDuration(businessIssueTiming{start: base, runs: tc.runs}, at(1440), tc.events)
			if (got != nil) != tc.known || (got != nil && *got != tc.want*60000) {
				t.Fatalf("execution=%v want %d minutes known=%v", got, tc.want, tc.known)
			}
		})
	}
}

func TestBusinessDeliveryEvidenceScope(t *testing.T) {
	at := time.Date(2026, 12, 31, 16, 0, 0, 0, time.UTC)
	filter := domain.AnalyticsFilter{ProjectIDs: []string{"visible"}, From: at, To: at, TimeZone: "Asia/Shanghai"}
	report := domain.BusinessDomainReport{
		Projects: []domain.BusinessDomainProjectUsage{
			{AnalyticsProjectUsage: domain.AnalyticsProjectUsage{ProjectID: "visible"}, BusinessDomainID: "group"},
			{AnalyticsProjectUsage: domain.AnalyticsProjectUsage{ProjectID: "hidden"}},
		},
		BusinessDomains: []domain.BusinessDomainUsage{{ID: "group"}, {ID: ""}},
	}
	historical := domain.Run{
		ID: "legacy", Status: "succeeded", CreatedAt: at.Add(-time.Hour), UpdatedAt: at.Add(time.Hour),
		Timing:           &domain.RunTiming{WallMs: time.Hour.Milliseconds()},
		ExecutionContext: domain.TelemetryContext{IssueID: "task"}, Usage: domain.TokenUsage{TotalTokens: 42},
	}
	foreign := historical
	foreign.ID, foreign.ExecutionContext.ProjectID = "other", "hidden"
	data := DeliveryEvidence{
		Issues: []domain.Issue{
			{ID: "task", ProjectID: "visible", Status: "done"},
			{ID: "secret", ProjectID: "hidden", Status: "done", CompletedAt: at},
			{ID: domain.BaselinePromoteIssueID, ProjectID: "visible", Status: "open"},
		},
		Runs: []domain.Run{historical, foreign},
		States: []domain.MRDeliveryState{
			{IssueID: "task", State: "merged", MergedAt: at, MRProject: "repo", MRIID: 1},
			{IssueID: "task", State: "opened", MergedAt: at, MRIID: 2},
			{IssueID: "secret", State: "merged", MergedAt: at},
			{IssueID: domain.BaselinePromoteIssueID, State: "merged", MergedAt: at},
		},
		Refs:   map[string][]domain.DeliveryMR{"legacy": {{Project: "repo", IID: 1}}},
		Events: map[string][]domain.RunEvent{"legacy": {{Type: "run.succeeded", Timestamp: at}}},
	}
	if got := data.MergeCandidateRuns(filter); len(got) != 1 || got[0].ID != "legacy" {
		t.Fatalf("merge candidates = %+v", got)
	}
	if err := PopulateBusinessDeliveryMetrics(&report, filter, data); err != nil {
		t.Fatal(err)
	}
	m := report.DeliveryMetrics
	if m.CompletedIssues != 1 || m.EstimatedCompletionIssues != 1 || m.CompletedTokens != 42 || m.P95CycleDurationMs != time.Hour.Milliseconds() || m.MergedMRs != 1 || m.CompletionToMergeSamples != 1 {
		t.Fatalf("unexpected metrics %+v", m)
	}
	if len(report.DeliveryTrend) != 1 || report.DeliveryTrend[0].Date != "2027-01-01" {
		t.Fatalf("trend %+v", report.DeliveryTrend)
	}
	if report.Projects[0].DeliveryMetrics.CompletedTokens != 42 || report.BusinessDomains[0].DeliveryMetrics.MergedMRs != 1 || report.Projects[1].DeliveryMetrics.CompletedIssues != 0 || report.BusinessDomains[1].DeliveryMetrics.MergedMRs != 0 {
		t.Fatalf("incorrect project/domain attribution %+v", report)
	}
	filter.ProjectIDs = []string{}
	if err := PopulateBusinessDeliveryMetrics(&report, filter, data); err != nil {
		t.Fatal(err)
	}
	zero := domain.BusinessDeliveryMetrics{}
	if report.DeliveryMetrics != zero || report.Projects[0].DeliveryMetrics != zero || report.BusinessDomains[0].DeliveryMetrics != zero || report.DeliveryTrend == nil || len(report.DeliveryTrend) != 0 || len(data.MergeCandidateRuns(filter)) != 0 {
		t.Fatalf("empty scope retained evidence %+v", report)
	}
}
