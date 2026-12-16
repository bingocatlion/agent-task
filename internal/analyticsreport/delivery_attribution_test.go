// SPDX-License-Identifier: GPL-3.0-only

package analyticsreport

import (
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestWeeklyThroughputBoundariesAndAttribution(t *testing.T) {
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	start := now.AddDate(0, 0, -7)
	items := []domain.AnalyticsDelivery{
		{IssueID: "one", UserID: "alice", Delivered: true, LastRunAt: start},
		{IssueID: "one", UserID: "alice", Delivered: true, LastRunAt: now},
		{IssueID: "two", UserID: "bob", Delivered: true, LastRunAt: now.Add(time.Minute)},
		{IssueID: "three", Delivered: true, LastRunAt: now},
		{IssueID: "old", UserID: "carol", Delivered: true, LastRunAt: start.Add(-time.Nanosecond)},
		{IssueID: "future", UserID: "dave", Delivered: true, LastRunAt: now.Add(time.Minute + time.Nanosecond)},
		{IssueID: "undated", UserID: "eve", Delivered: true},
		{IssueID: "pending", UserID: "frank", LastRunAt: now},
	}
	var s domain.AnalyticsSummary
	ApplyWeeklyThroughput(&s, items, now)
	if s.WeeklyDeliveredIssues != 3 || s.WeeklyActiveContributors != 2 || s.WeeklyThroughputPerUser != 1.5 {
		t.Fatalf("weekly %+v", s)
	}
	ApplyWeeklyThroughput(&s, nil, now)
	if s.WeeklyThroughputPerUser != 0 || s.WeeklyDeliveredIssues != 0 || s.WeeklyActiveContributors != 0 {
		t.Fatal("stale throughput")
	}
	groups := map[string]*domain.BusinessDomainUsage{"": {}, "a": {}}
	AddBusinessDeliveryCounts(items, map[string]string{"one": "p", "two": "q", "three": "outside", "pending": "q"}, map[string]string{"p": "a", "q": ""}, groups)
	if groups["a"].Delivered != 2 || groups[""].Delivered != 1 {
		t.Fatalf("group counts %d %d", groups["a"].Delivered, groups[""].Delivered)
	}
}

func TestVerifiedDeliveriesScopeCoverageAndTiming(t *testing.T) {
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	filter := domain.AnalyticsFilter{ProjectIDs: []string{"one", "two"}, From: now.Add(-time.Hour), To: now}
	var issues []domain.Issue
	var runs []domain.Run
	proof := map[string]DeliveryConfirmation{}
	add := func(id, project string, actor int64) *domain.Run {
		issues = append(issues, domain.Issue{ID: id, ProjectID: project, Status: "done", DeliveryState: "merged"})
		runs = append(runs, domain.Run{ID: "run-" + id, CreatedAt: filter.From, UpdatedAt: now, Status: "succeeded", ExecutionContext: domain.TelemetryContext{ProjectID: project, IssueID: id, ResponsibleUserID: actor}})
		proof[id] = DeliveryConfirmation{RunID: "run-" + id}
		return &runs[len(runs)-1]
	}
	add("a", "one", 4)
	issues[0].TapdID = "story"
	add("b", "one", 5).CreatedAt = now
	issues[1].TapdID = "story"
	add("c", "two", 0)
	issues[2].TapdID = "story"
	issues[2].AssigneeUserID = 7
	add("missing", "one", 0).UpdatedAt = time.Time{}
	add("unverified", "one", 8)
	delete(proof, "unverified")
	add("conversation", "one", 9).Kind = domain.RunKindWorkspace
	add("wrong", "one", 10).ExecutionContext.ProjectID = "two"
	add("outside", "other", 11)
	add("early", "one", 12).CreatedAt = filter.From.Add(-time.Nanosecond)
	add("stale", "one", 13)
	proof["stale"] = DeliveryConfirmation{RunID: "old"}
	add("failed", "one", 14).Status = "failed"
	add("originless", "one", 15).ExecutionContext.ProjectID = ""
	got := VerifiedDeliveries(filter, issues, runs, proof)
	if len(got.Rows) != 3 || got.UnresolvedGroups != 4 || got.MissingEndTimes != 1 || got.MissingContributors != 1 {
		t.Fatalf("partial scope %+v", got)
	}
	users := map[string]string{}
	for _, row := range got.Rows {
		users[row.IssueID] = row.UserID
	}
	if users["b"] != "5" || users["c"] != "7" || users["missing"] != "" {
		t.Fatalf("attribution %v", users)
	}
	var summary domain.AnalyticsSummary
	ApplyWeeklyThroughput(&summary, got.Rows, now)
	if summary.WeeklyDeliveredIssues != 2 || summary.WeeklyActiveContributors != 2 {
		t.Fatalf("missing end became weekly %+v", summary)
	}
	if unscoped := VerifiedDeliveries(domain.AnalyticsFilter{}, issues, runs, proof); len(unscoped.Rows) != 0 {
		t.Fatal("unscoped delivery")
	}
}
