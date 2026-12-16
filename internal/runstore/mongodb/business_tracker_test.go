// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"testing"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

// Exercise both storage adapters. A failed retry, a child and a conversation
// all contribute usage. None is another successful top-level LOOP.
func TestMongoBusinessTrackerSQLParity(t *testing.T) {
	ctx, stores, peer := mongoDeliveryFixture(t)
	sql, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sql.Close)
	now := time.Now().UTC().Truncate(time.Second)
	f := domain.AnalyticsFilter{ProjectIDs: []string{"one"}, From: now.Add(-6 * time.Hour), To: now, TimeZone: "UTC", Grain: "day"}
	for _, id := range []string{"issue-one", "chat", "bug"} {
		issue := domain.Issue{ID: id, ProjectID: "one", Title: "Work", Status: "todo"}
		if err := sql.PutIssue(issue); err != nil {
			t.Fatal(err)
		}
		if id != "issue-one" {
			if err := stores.Issues.PutIssue(issue); err != nil {
				t.Fatal(err)
			}
		}
	}
	mr := mongoConversationMR(71, 19)
	mr.State = "unknown"
	for _, ledger := range []deliverystore.Conversation{sql.DeliveryRepo, stores.Deliveries} {
		keys, err := ledger.RegisterConversationMRs(ctx, "one", "chat", []deliverystore.ConversationMR{mr})
		if err != nil || len(keys) != 1 {
			t.Fatalf("registration %v %v", keys, err)
		}
	}
	if err := sql.UpdateMRDeliveryState(mr.Project, mr.IID, "merged", "main", now, now); err != nil {
		t.Fatal(err)
	}
	if err := stores.Deliveries.RecordMRState(ctx, domain.MRDeliveryKey{Project: mr.Project, IID: mr.IID}, "merged", "main", now, now); err != nil {
		t.Fatal(err)
	}
	for i, tc := range []struct {
		id, issue, status string
		tokens            int64
	}{
		{"old", "issue-one", "succeeded", 1000},
		{"retry", "issue-one", "failed", 1},
		{"parent", "issue-one", "succeeded", 2},
		{"child", "issue-one", "succeeded", 4},
		{"failed", "bug", "failed", 8},
		{"direct", "chat", "running", 16},
	} {
		run := fixtureRun("one", tc.id)
		run.CreatedAt = f.From.Add(time.Duration(i-1) * time.Hour)
		run.UpdatedAt = run.CreatedAt.Add(time.Minute)
		run.Status = tc.status
		run.ExecutionContext.IssueID = tc.issue
		if tc.id == "child" {
			run.ExecutionContext.ParentRunID = "parent"
		}
		run.WorkflowSnapshot = domain.WorkflowDefinition{ID: run.WorkflowID, MetricCategory: domain.MetricCategoryRequirement, Nodes: []domain.WorkflowNode{{ID: "build", MetricStage: "development"}}}
		if tc.issue == "bug" {
			run.WorkflowSnapshot.MetricCategory = domain.MetricCategoryBugfix
		}
		run.Usage = domain.TokenUsage{InputTokens: tc.tokens, TotalTokens: tc.tokens, CostUSD: 0.25, CostStatus: "reported"}
		run.Nodes = map[string]*domain.NodeRun{"build": {NodeID: "build", StartedAt: run.CreatedAt, FinishedAt: run.UpdatedAt, Status: tc.status, Usage: run.Usage}}
		run.Events = []domain.RunEvent{
			{ID: tc.id + "-start", RunID: tc.id, NodeID: "build", Type: "node.started", Timestamp: run.CreatedAt},
			{ID: tc.id + "-end", RunID: tc.id, NodeID: "build", Type: "node." + tc.status, Timestamp: run.UpdatedAt},
			{ID: tc.id + "-done", RunID: tc.id, Type: "run." + tc.status, Timestamp: run.UpdatedAt},
		}
		if tc.id == "direct" {
			run.Kind, run.Nodes, run.Events = domain.RunKindWorkspace, nil, nil
			run.WorkflowSnapshot = domain.WorkflowDefinition{}
			run.Usage.CostUSD, run.Usage.CostStatus = 0, "unknown"
		}
		if err := sql.PutRun(run); err != nil {
			t.Fatal(err)
		}
		if err := stores.Runs.insertRun(ctx, run, ""); err != nil {
			t.Fatal(err)
		}
	}
	want, err := sql.BusinessDomainReport(f, []domain.Project{{ID: "one"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	in, err := peer.Deliveries.BusinessDeliveryInput(ctx, f, 19, false)
	if err != nil {
		t.Fatal(err)
	}
	var got domain.BusinessDomainReport
	if err := in.PopulateDelivery(&got); err != nil {
		t.Fatal(err)
	}
	d := got.Delivery
	if in.Tracker == nil || in.Tracker.AttributionDifferences != 1 || in.Tracker.MissingMRObservations != 0 || d != want.Delivery || d.Issues != 3 || d.CompletedIssues != 1 || d.DirectDelivered != 1 || d.RequirementCount != 1 || d.BugFixCount != 1 || d.TotalTokens != 31 || d.TotalCostCNY <= 0 || d.CostUnknownIssues != 1 || d.MRMerged != 1 || d.AverageExecutionDurationMs != 90000 {
		t.Fatalf("tracker SQL %+v MongoDB %+v", want.Delivery, d)
	}
	if in.Verified == nil || len(in.Verified.Rows) != 0 {
		t.Fatal("raw tracker observations became verified mainline proof")
	}
}

func TestMongoBusinessTrackerRejectsCrossProjectEvidence(t *testing.T) {
	ctx, stores, peer := mongoDeliveryFixture(t)
	mr := mongoConversationMR(722, 19)
	mr.State = "unknown"
	keys, err := stores.Deliveries.RegisterConversationMRs(ctx, "one", "issue-one", []deliverystore.ConversationMR{mr})
	if err != nil || len(keys) != 1 {
		t.Fatalf("registration: %v %v", keys, err)
	}
	now := time.Now().UTC()
	if err := stores.Deliveries.RecordMRState(ctx, keys[0], "merged", "main", now.Add(-time.Hour), now); err != nil {
		t.Fatal(err)
	}
	for _, a := range []struct {
		id, project, issue string
		tokens             int64
	}{
		{"own", "one", "issue-one", 10},
		{"borrow-mr", "two", "issue-two", 20},
		{"borrow-issue", "two", "issue-one", 100},
	} {
		run := fixtureRun(a.project, a.id)
		run.CreatedAt, run.UpdatedAt = now.Add(-2*time.Hour), now.Add(-time.Hour)
		run.Events = nil
		run.ExecutionContext.IssueID = a.issue
		run.Status = "succeeded"
		run.Usage.TotalTokens = a.tokens
		if err := stores.Runs.insertRun(ctx, run, ""); err != nil {
			t.Fatal(err)
		}
		run.Artifacts = []domain.Artifact{{ID: "mr", Name: "mr-body", Content: mr.URL, CreatedAt: run.CreatedAt}}
		if err := stores.Runs.PutRun(run); err != nil {
			t.Fatal(err)
		}
	}
	f := domain.AnalyticsFilter{ProjectIDs: []string{"one", "two"}, TimeZone: "UTC", Grain: "day"}
	in, err := peer.Deliveries.BusinessDeliveryInput(ctx, f, 19, false)
	if err != nil {
		t.Fatal(err)
	}
	if in.Tracker == nil || in.Tracker.Summary.Issues != 2 || in.Tracker.Summary.TotalTokens != 30 || in.Tracker.Summary.Delivered != 1 || in.Tracker.MissingMRObservations != 1 || in.Tracker.AttributionDifferences != 1 {
		t.Fatalf("cross-project evidence changed delivery counts: %+v", in.Tracker)
	}
	f.ProjectIDs = []string{"two"}
	in, err = peer.Deliveries.BusinessDeliveryInput(ctx, f, 19, false)
	if err != nil {
		t.Fatal(err)
	}
	if in.Tracker == nil || in.Tracker.Summary.Issues != 1 || in.Tracker.Summary.TotalTokens != 20 || in.Tracker.Summary.Delivered != 0 || in.Tracker.MissingMRObservations != 1 {
		t.Fatalf("single project borrowed hidden delivery data: %+v", in.Tracker)
	}
}
