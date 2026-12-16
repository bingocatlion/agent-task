// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"sync"
	"testing"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoBusinessDeliveryInputEmptyScope(t *testing.T) {
	var r *DeliveryRepo
	for _, ids := range [][]string{nil, {}, {"a"}} {
		input, err := r.BusinessDeliveryInput(t.Context(), domain.AnalyticsFilter{ProjectIDs: ids, ProjectID: "b"}, 1, true)
		if err != nil || len(input.Projects) > 0 || len(input.Evidence.Runs) > 0 {
			t.Fatalf("empty scope: %+v %v", input, err)
		}
	}
	if _, err := r.BusinessDeliveryInput(t.Context(), domain.AnalyticsFilter{ProjectIDs: []string{""}}, 1, true); err == nil {
		t.Fatal("blank project scope")
	}
}

func TestMongoBusinessDeliveryInputReplicaSet(t *testing.T) {
	var mu sync.Mutex
	var observe bool
	var transactionID string
	seen := map[string]bool{}
	ctx, runs := testRepo(t, &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		mu.Lock()
		defer mu.Unlock()
		if !observe || cmd.CommandName != "find" {
			return
		}
		name := cmd.Command.Lookup("find").StringValue()
		id := cmd.Command.Lookup("lsid").String() + cmd.Command.Lookup("txnNumber").String()
		if transactionID == "" {
			transactionID = id
		}
		if transactionID != id || cmd.Command.Lookup("autocommit").Type == 0 {
			t.Errorf("read outside delivery snapshot: %s", name)
		}
		seen[name] = true
	}})
	stores, _, err := OpenExecutionStores(ctx, runs.db, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range []domain.BusinessDomain{{ID: "a", Name: "First", Active: true, ViewerIDs: []int64{42}}, {ID: "b", Name: "Next", Active: true, ManagerIDs: []int64{43}}} {
		if err := stores.BusinessDomains.PutBusinessDomain(d, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"visible", "empty", "other"} {
		if err := stores.Projects.PutProject(domain.Project{ID: id, Name: id, OwnerID: 42}); err != nil {
			t.Fatal(err)
		}
	}
	if err := stores.Projects.SetProjectBusinessDomain("visible", "", "a", 42, "initial", true); err != nil {
		t.Fatal(err)
	}
	if err := stores.Issues.PutIssue(domain.Issue{ID: "task", ProjectID: "visible", Status: "todo"}); err != nil {
		t.Fatal(err)
	}
	mrs := []deliverystore.ConversationMR{mongoConversationMR(1, 42), mongoConversationMR(2, 42)}
	mrs[1].Project = "team/other"
	mrs[1].URL = domain.GongfengMRURL(mrs[1].Project, mrs[1].IID)
	keys, err := stores.Deliveries.RegisterConversationMRs(ctx, "visible", "task", mrs)
	if err != nil || len(keys) != 2 {
		t.Fatalf("registration: %v %v", keys, err)
	}
	issue, err := stores.Issues.PatchIssue("task", func(issue *domain.Issue) error { issue.Status = "done"; return nil })
	if err != nil || issue.CompletedAt.IsZero() {
		t.Fatalf("completion: %v %v", issue.CompletedAt, err)
	}
	at := issue.CompletedAt
	for i, key := range keys {
		merged := at.Add(time.Duration(1+i*24) * time.Hour)
		if err := stores.Deliveries.RecordMRState(ctx, key, "merged", "main", merged, merged.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	for i, id := range []string{"early", "final", "foreign"} {
		run := fixtureRun([]string{"", "visible", "other"}[i], id)
		run.ExecutionContext.IssueID = issue.ID
		run.CreatedAt = at.Add(-time.Duration(49-i*48) * time.Hour)
		run.Usage.TotalTokens = int64(10 + i)
		run.Events = nil
		for j, kind := range []string{"node.started", "node.succeeded", "run.succeeded"} {
			run.Events = append(run.Events, domain.RunEvent{ID: id + kind, RunID: id, NodeID: "build", Type: kind, Timestamp: run.CreatedAt.Add(time.Duration(j) * time.Minute)})
		}
		run.Status = "succeeded"
		if err := runs.insertRun(ctx, run, ""); err != nil {
			t.Fatal(err)
		}
		if id == "final" {
			run.Artifacts = []domain.Artifact{{ID: "mr", Name: "mr-body", Content: mrs[0].URL + "\n" + mrs[1].URL, CreatedAt: run.CreatedAt}}
			if err := runs.PutRun(run); err != nil {
				t.Fatal(err)
			}
		}
	}
	hash := digestBytes([]byte("fixture"))
	if err := stores.Insights.CreateInsightSource(domain.InsightSource{ID: "ci", ProjectID: "visible", ExpiresAt: time.Now().Add(time.Hour)}, hash); err != nil {
		t.Fatal(err)
	}
	zero := 0.0
	execution := domain.InsightExecution{ID: "event", ExternalExecutionID: "external-1", Type: "workflow_execution", Workflow: domain.InsightWorkflow{ID: "wf", Name: "CI"}, StartedAt: at.Add(-4 * time.Hour), FinishedAt: at, Status: "succeeded", Usage: []domain.InsightUsage{{Provider: "p", Model: "m", InputTokens: 30, OutputTokens: 5, CostStatus: "reported", CostUSD: &zero}}}
	if duplicate, err := stores.Insights.CommitInsightExecution(ctx, "ci", hash, execution); err != nil || duplicate {
		t.Fatalf("external observation %v %v", duplicate, err)
	}
	outside := execution
	outside.ID, outside.ExternalExecutionID = "outside", "external-2"
	outside.FinishedAt = at.Add(26*time.Hour + time.Nanosecond)
	if duplicate, err := stores.Insights.CommitInsightExecution(ctx, "ci", hash, outside); err != nil || duplicate {
		t.Fatalf("outside observation %v %v", duplicate, err)
	}
	if err := stores.Insights.RevokeInsightSource("ci", time.Now()); err != nil {
		t.Fatal(err)
	}
	filter := domain.AnalyticsFilter{ProjectIDs: []string{"visible", "empty", "visible"}, From: at.Add(-2 * time.Hour), To: at.Add(26 * time.Hour), TimeZone: "UTC", Grain: "day"}
	mu.Lock()
	observe = true
	mu.Unlock()
	input, err := stores.Deliveries.BusinessDeliveryInput(ctx, filter, 42, false)
	mu.Lock()
	observe = false
	mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{projectEntries, businessDomainEntries, issueEntries, runSnapshots, runEntries, mrDeliveryStates, insightSources, insightExecutions} {
		if !seen[name] {
			t.Fatalf("missing transaction read: %s", name)
		}
	}
	var out domain.BusinessDomainReport
	if err := input.PopulateDelivery(&out); err != nil {
		t.Fatal(err)
	}
	if len(input.External) != 1 || input.External[0].SourceID != "ci" || out.Summary.TotalRuns != 2 || out.Summary.ExternalRuns != 1 || out.Summary.TotalTokens != 46 || out.Summary.MergedMRs != 2 || out.Summary.ExecutionAverageDurationMs != time.Minute.Milliseconds() {
		t.Fatalf("execution overview %+v", out.Summary)
	}
	m := out.DeliveryMetrics
	if len(input.Evidence.Runs) != 2 || m.CompletedIssues != 1 || m.CompletedTokens != 21 || m.AverageCycleDurationMs != (49*time.Hour).Milliseconds() || m.AverageExecutionDurationMs != (2*time.Minute).Milliseconds() || m.MergedMRs != 2 || m.CompletionToMergeSamples != 2 || m.AverageCompletionToMergeMs != (14*time.Hour-2*time.Minute).Milliseconds() {
		t.Fatalf("delivery metrics %+v refs=%v", m, input.Evidence.Refs)
	}
	if len(out.Projects) != 2 || out.Projects[0].ProjectID != "empty" || out.Projects[0].DeliveryMetrics.CompletedIssues != 0 || out.Projects[1].Tokens != 46 || out.Projects[1].DeliveryMetrics.CompletedTokens != 21 || len(out.BusinessDomains) != 2 || out.BusinessDomains[0].ID != "a" || out.BusinessDomains[0].DeliveryMetrics.MergedMRs != 2 || out.BusinessDomains[1].ID != "" {
		t.Fatalf("grouping: %+v", out)
	}
	if err := stores.Projects.SetProjectBusinessDomain("visible", "a", "b", 1, "move", false); err != nil {
		t.Fatal(err)
	}
	if stale, err := stores.Deliveries.BusinessDeliveryInput(ctx, filter, 42, false); err == nil || len(stale.Projects) != 0 {
		t.Fatal("stale viewer received reassigned project")
	}
	filter.ProjectIDs = []string{"visible"}
	next, err := stores.Deliveries.BusinessDeliveryInput(ctx, filter, 43, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := next.PopulateDelivery(&out); err != nil || len(out.BusinessDomains) != 1 || out.BusinessDomains[0].ID != "b" || out.BusinessDomains[0].Tokens != 46 || out.BusinessDomains[0].DeliveryMetrics.CompletedTokens != 21 {
		t.Fatalf("reassignment: %+v %v", out, err)
	}
	if _, err := runs.db.Collection(runEntries).UpdateOne(ctx, runKindFilter("final", artifactEntry), bson.M{"$set": bson.M{"payload": []byte("broken")}}); err != nil {
		t.Fatal(err)
	}
	if partial, err := stores.Deliveries.BusinessDeliveryInput(ctx, filter, 43, false); err == nil || len(partial.Projects) != 0 {
		t.Fatal("returned partial evidence for damaged candidate artifact")
	}
}
