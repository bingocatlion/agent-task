// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"strings"
	"testing"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/apperr"
	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoBusinessNativeProviderThreeRepositories(t *testing.T) {
	const tools = "https://github.com/team/tools"
	ctx, stores, run, issue := mongoMultiMRFixture(t, false, domain.Repository{ID: "tools", Name: "tools", CloneURL: tools + ".git", DefaultBranch: "release"})
	ledger := stores.Deliveries
	user, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: "provider-report-operator"})
	if err != nil {
		t.Fatal(err)
	}
	actor := projectstore.BusinessReportActor{UserID: user.ID, LoginName: user.LoginName, AllowlistedAdmin: true}
	reportFilter := domain.AnalyticsFilter{Grain: "day", TimeZone: "UTC"}
	mustBeUnavailable := func(code string) {
		t.Helper()
		report, err := ledger.BusinessDomainReport(ctx, "all", reportFilter, actor)
		app, ok := apperr.As(err)
		if !ok || app.Kind != apperr.Unavailable || app.Fields["code"] != code || !report.GeneratedAt.IsZero() {
			t.Fatalf("published incomplete provider report: %+v %v", report, err)
		}
	}
	claims, _, err := ledger.DiscoverMRPage(ctx, "", 10)
	if err != nil || len(claims) != 3 || claims[0].Row.MRURL != multiWeb+"/pull/8" || claims[1].Row.MRURL != multiAPI+"/-/merge_requests/8" || claims[2].Row.MRURL != tools+"/pull/8" {
		t.Fatalf("native claims: %v %v", claims, err)
	}
	read := func() analyticsreport.BusinessDeliveryInput {
		t.Helper()
		in, err := ledger.BusinessDeliveryInput(ctx, domain.AnalyticsFilter{ProjectIDs: []string{issue.ProjectID}, TimeZone: "UTC", Grain: "day"}, issue.AssigneeUserID, false)
		if err != nil || in.Tracker == nil || in.Verified == nil {
			t.Fatalf("read native business evidence: %+v %v", in.Tracker, err)
		}
		return in
	}
	in := read()
	if in.Tracker.Summary.TotalMRs != 3 || in.Tracker.Summary.Delivered != 0 || in.Tracker.MissingMRObservations != 3 || in.Tracker.MissingNativeRepositories != 0 || len(in.Evidence.States) != 0 {
		t.Fatalf("candidate URLs promoted to observations: %+v", in.Tracker)
	}
	mustBeUnavailable("business_report_evidence_unavailable")
	now := time.Now().UTC().Add(time.Second)
	for _, direct := range []struct {
		claim          deliverystore.PollClaim
		remote, target string
	}{{claims[0], multiWeb, "main"}, {claims[2], tools, "release"}} {
		if err := ledger.RecordMRPoll(ctx, direct.claim, direct.remote, "merged", direct.target, now, now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	_, revision := mongoMRMainlineAuthority(t, ctx, ledger, issue.AssigneeUserID, "git.example.org", domain.GitPlatformGitLab)
	merge := deliverystore.MergeCoordinates{ProjectID: 17, SourceSHA: strings.Repeat("a", 40), MergeSHA: strings.Repeat("b", 40)}
	o := deliverystore.MRObservation{State: "merged", Target: "baseline", MergedAt: now, CheckedAt: now.Add(2 * time.Minute), Merge: merge}
	if err := ledger.RecordMRObservation(ctx, claims[1], multiAPI, o); err != nil {
		t.Fatal(err)
	}
	in = read()
	if got := in.Tracker; got.MissingMRObservations != 0 || got.MissingNativeRepositories != 0 || got.Summary.TotalMRs != 3 || got.Summary.MRMerged != 2 || got.Summary.MRIntegrated != 1 || got.Summary.Delivered != 0 || len(in.Evidence.States) != 3 || len(in.Verified.Rows) != 0 {
		t.Fatalf("integration confused with mainline delivery: %+v", got)
	}
	pending, err := ledger.PendingMRPage(ctx, now.Add(time.Hour), domain.MRDeliveryKey{}, 10)
	if err != nil || len(pending) != 1 || pending[0].RepositoryID != "api" || pending[0].Integration.Default != "release" {
		t.Fatalf("pending promotion: %v %v", pending, err)
	}
	o.CheckedAt = now.Add(3 * time.Minute)
	o.Check = deliverystore.MainlineCheck{Authority: revision, Branch: "release", Tip: strings.Repeat("c", 40), Base: merge.MergeSHA, Commit: merge.MergeSHA, FirstParent: strings.Repeat("d", 40), SourceParent: merge.SourceSHA, ObservedNS: o.CheckedAt.Add(time.Second).UnixNano()}
	if err := ledger.RecordMRObservation(ctx, pending[0], multiAPI, o); err != nil {
		t.Fatal(err)
	}
	in = read()
	var report domain.BusinessDomainReport
	if err := in.PopulateDelivery(&report); err != nil {
		t.Fatal(err)
	}
	if got := in.Tracker; got.MissingMRObservations != 0 || got.AttributionDifferences != 0 || got.Summary.TotalMRs != 3 || got.Summary.MRMerged != 3 || got.Summary.MRIntegrated != 0 || got.Summary.Delivered != 1 || len(in.Verified.Rows) != 1 || in.Verified.Rows[0].RunID != run.ID || len(in.Evidence.Refs[run.ID]) != 3 || report.Summary.MergedMRs != 3 || report.DeliveryMetrics.MergedMRs != 3 {
		t.Fatalf("provider-backed delivery did not reach all report projections: %+v %+v", got, in.Verified)
	}
	published, err := ledger.BusinessDomainReport(ctx, "all", reportFilter, actor)
	if err != nil || published.Delivery != report.Delivery || published.Summary.MergedMRs != 3 ||
		len(published.BusinessDomains) != 1 || published.BusinessDomains[0].Delivered != 1 {
		t.Fatalf("complete provider report: %+v %v", published, err)
	}
	ledger.reportArchive = businessReportArchive{projectID: issue.ProjectID}
	mustBeUnavailable("business_report_history_unavailable")
	ledger.reportArchive = businessReportArchive{}

	// Keep the same host key, URL, and merged state. A different local
	// binding must remove both the merge clock sample and delivery proof.
	key := domain.MRDeliveryKey{Project: claims[2].Row.MRProject, IID: claims[2].Row.MRIID}
	if _, err := ledger.db.Collection(mrDeliveryStates).UpdateOne(ctx, idFilter(key), bson.M{"$set": bson.M{"registration_repository": "web"}}); err != nil {
		t.Fatal(err)
	}
	in = read()
	if got := in.Tracker; got.MissingMRObservations != 1 || got.Summary.TotalMRs != 3 || got.Summary.MRMerged != 2 || got.Summary.Delivered != 0 || len(in.Verified.Rows) != 0 || len(in.Evidence.States) != 2 || len(in.Evidence.Refs[run.ID]) != 2 {
		t.Fatalf("a host key from another binding was used as delivery evidence: %+v", got)
	}
	mustBeUnavailable("business_report_evidence_unavailable")
}

func TestMongoBusinessNativeManagedGongfengReferenceWithoutObservation(t *testing.T) {
	remote := "https://" + domain.GongfengRepositoryHost() + "/checked/native"
	ctx, stores, _, issue := mongoMultiMRFixture(t, true, domain.Repository{ID: "managed", Name: "managed", CloneURL: remote + ".git", DefaultBranch: "master"})
	ledger := stores.Deliveries
	claims, _, err := ledger.DiscoverMRPage(ctx, "", 10)
	if err != nil || len(claims) != 1 || claims[0].RepositoryID != "web" {
		t.Fatalf("unsupported or mismatched checkout was offered to poller: %v %v", claims, err)
	}
	in, err := ledger.BusinessDeliveryInput(ctx, domain.AnalyticsFilter{ProjectIDs: []string{issue.ProjectID}}, issue.AssigneeUserID, false)
	if err != nil || in.Tracker == nil || in.Tracker.Summary.TotalMRs != 2 || in.Tracker.MissingNativeRepositories != 1 || in.Tracker.MissingMRObservations != 2 || in.Tracker.Summary.Delivered != 0 {
		t.Fatalf("unconfirmed managed ref or cross-checkout text: %+v %v", in.Tracker, err)
	}
}
