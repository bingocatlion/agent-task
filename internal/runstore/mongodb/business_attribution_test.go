// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/repositorystore"
)

func TestMongoBusinessConversationAttribution(t *testing.T) {
	ctx, stores, peer := mongoDeliveryFixture(t)
	const remote = "https://git.example.org/team/repo"
	const owner = 19
	repo, err := stores.Repositories.SaveRepository(ctx, domain.Repository{ID: "repo", Name: "repo", ProjectID: "one", CloneURL: remote + ".git", DefaultBranch: "main"}, domain.Repository{}, repositorystore.Actor{UserID: owner})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	run := fixtureRun("one", "conversation")
	run.Kind, run.Nodes, run.Events = domain.RunKindWorkspace, nil, nil
	run.ExecutionContext.IssueID = "issue-one"
	run.CreatedAt, run.UpdatedAt = now.Add(-time.Hour), now.Add(-time.Minute)
	run.Usage.TotalTokens = 41
	if err := stores.Runs.insertRun(ctx, run, ""); err != nil {
		t.Fatal(err)
	}
	ledger := stores.Deliveries
	user, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: "conversation-report-operator"})
	if err != nil {
		t.Fatal(err)
	}
	actor := projectstore.BusinessReportActor{UserID: user.ID, LoginName: user.LoginName, AllowlistedAdmin: true}
	mr := deliverystore.ConversationMR{DeliveryMR: domain.DeliveryMR{RepositoryID: repo.ID, Project: "gitlab:git.example.org/team/repo", IID: 8, URL: remote + "/-/merge_requests/8"}, RegisteredBy: owner}
	keys, err := ledger.RegisterConversationMRs(ctx, "one", "issue-one", []deliverystore.ConversationMR{mr})
	if err != nil || len(keys) != 1 {
		t.Fatalf("register %v %v", keys, err)
	}
	filter := domain.AnalyticsFilter{ProjectIDs: []string{"one"}, From: run.CreatedAt, To: now, TimeZone: "UTC", Grain: "day"}
	check := func(want int) {
		t.Helper()
		in, err := peer.Deliveries.BusinessDeliveryInput(ctx, filter, owner, false)
		if err != nil || in.Verified == nil || len(in.Verified.Rows) != want || in.Verified.UnresolvedGroups != 1-want {
			t.Fatalf("verified %+v %v", in.Verified, err)
		}
		if want == 1 {
			row := in.Verified.Rows[0]
			if !row.DirectDelivery || !row.Delivered || row.SOPSucceeded || row.UserID != "12" || row.RunID != run.ID || !row.LastRunAt.Equal(run.UpdatedAt) {
				t.Fatalf("direct %+v", row)
			}
		}
		var out domain.BusinessDomainReport
		if err := in.PopulateDelivery(&out); err != nil {
			t.Fatal(err)
		}
		if len(out.BusinessDomains) != 1 || out.BusinessDomains[0].Delivered != want || out.Summary.WeeklyDeliveredIssues != want || out.Summary.ConversationTokens != 41 || out.Summary.TotalRuns != 0 {
			t.Fatalf("report %+v", out)
		}
	}
	check(0)
	claims, err := ledger.PendingMRPage(ctx, now, domain.MRDeliveryKey{}, 64)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claims %+v %v", claims, err)
	}
	if err := ledger.RecordMRPoll(ctx, claims[0], remote, "merged", "main", now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	check(1)
	reportFilter := filter
	reportFilter.ProjectIDs = nil
	report, err := peer.Deliveries.BusinessDomainReport(ctx, "unclassified", reportFilter, actor)
	if err != nil || report.Delivery.DirectDelivered != 1 || report.Summary.WeeklyDeliveredIssues != 1 ||
		report.Summary.ConversationTokens != 41 || report.Summary.ConversationIssuesDelivered != 1 {
		t.Fatalf("complete conversation report: %+v %v", report, err)
	}
	if _, err := ledger.BusinessDeliveryInput(ctx, filter, 12, false); err == nil {
		t.Fatal("workspace actor gained unclassified report permission")
	}
	if err := ledger.RecordMRState(ctx, keys[0], "merged", "main", now, now.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	check(0)
	_, err = peer.Deliveries.BusinessDomainReport(ctx, "unclassified", reportFilter, actor)
	app, ok := apperr.As(err)
	if !ok || app.Kind != apperr.Unavailable || app.Fields["code"] != "business_report_evidence_unavailable" {
		t.Fatalf("withdrawn conversation proof returned a report: %v", err)
	}
}
