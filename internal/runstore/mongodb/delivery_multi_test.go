// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"strings"
	"testing"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/repositorystore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	multiWeb = "https://github.com/team/web"
	multiAPI = "https://git.example.org/team/api"
)

func mongoMultiMRFixture(t *testing.T, invalid bool, extra ...domain.Repository) (context.Context, *ExecutionStores, domain.Run, domain.Issue) {
	t.Helper()
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	ctx := f.ctx
	stores, _, err := OpenExecutionStores(ctx, f.runs.db, nil)
	if err != nil {
		t.Fatal(err)
	}
	repositories := append([]domain.Repository{
		{ID: "web", Name: "web", ProjectID: intent.ProjectID, CloneURL: multiWeb + ".git", DefaultBranch: "main"},
		{ID: "api", Name: "api", ProjectID: intent.ProjectID, CloneURL: multiAPI + ".git", DefaultBranch: "release", IntegrateBranch: "baseline"},
	}, extra...)
	var ids []string
	var checkouts []domain.RepositoryContext
	for _, repo := range repositories {
		ids = append(ids, repo.ID)
		checkouts = append(checkouts, domain.RepositoryContext{RepositoryID: repo.ID})
	}
	if _, err := issues.PatchIssue(intent.IssueID, func(i *domain.Issue) error { i.RepositoryIDs = ids; return nil }); err != nil {
		t.Fatal(err)
	}
	issue, digest := issueDispatchSourceFixture(t, ctx, issues, intent)
	intent.ActorID = issue.AssigneeUserID
	for _, repo := range repositories {
		repo.ProjectID = intent.ProjectID
		if _, err := stores.Repositories.SaveRepository(ctx, repo, domain.Repository{}, repositorystore.Actor{UserID: intent.ActorID}); err != nil {
			t.Fatal(err)
		}
	}
	repos, err := gitcredentialstore.FreezeFixedRepositories(intent.ProjectID, intent.RunDispatchKey(), checkouts, stores.Repositories.Repository)
	if err != nil {
		t.Fatal(err)
	}
	if err := gitcredentialstore.ValidateFixedRepositories(repos); err != nil {
		t.Fatal(err)
	}
	run := issueDispatchRunFixture(issue, intent, "multi-mr")
	run.Repository, run.Repositories = repos[0], repos
	run.Nodes["mr"] = &domain.NodeRun{NodeID: "mr", Status: "pending"}
	result, err := api.CreateIssueDispatchedRun(ctx, IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest}, run)
	if err != nil {
		t.Fatal(err)
	}
	run = result.Run
	run.Status = "succeeded"
	run.Nodes["mr"] = &domain.NodeRun{NodeID: "mr", Status: "succeeded", Attempt: 2}
	add := func(id, dir, url string, attempt int) {
		run.Artifacts = append(run.Artifacts, domain.Artifact{ID: id, NodeID: "mr", Name: "mr-body", Path: "mr-body.md", RepositoryDir: dir, Attempt: attempt, Content: url})
	}
	add("old", repos[1].WorkspaceDir, multiAPI+"/-/merge_requests/4", 1)
	add("api", repos[1].WorkspaceDir, multiAPI+"/-/merge_requests/8", 2)
	add("web", repos[0].WorkspaceDir, multiWeb+"/pull/8", 2)
	add("unscoped", "", multiWeb+"/pull/99", 2)
	for i, repo := range extra {
		remote := strings.TrimSuffix(repo.CloneURL, ".git")
		path := "/-/merge_requests/8"
		if strings.HasPrefix(remote, "https://github.com/") {
			path = "/pull/8"
		}
		add(repo.ID+"-first", repos[i+2].WorkspaceDir, remote+path, 2)
		add(repo.ID+"-duplicate", repos[i+2].WorkspaceDir, remote+path, 2)
	}
	if invalid {
		add("wrong", repos[1].WorkspaceDir, multiWeb+"/pull/88", 2)
	}
	if err := api.PutRun(run); err != nil {
		t.Fatal(err)
	}
	return ctx, stores, run, issue
}

func TestMongoMRPollMultiRepository(t *testing.T) {
	ctx, stores, run, issue := mongoMultiMRFixture(t, false)
	ledger := stores.Deliveries
	claims, next, err := ledger.DiscoverMRPage(ctx, "", 1)
	if err != nil || next != run.ID || len(claims) != 2 || claims[0].RepositoryID != "web" || claims[1].RepositoryID != "api" || claims[0].Row.MRIID != 8 || claims[1].Row.MRIID != 8 {
		t.Fatalf("page %v %q %v", claims, next, err)
	}
	web, api := claims[0], claims[1]
	if rows, _, err := ledger.DiscoverMRPage(ctx, next, 1); err != nil || len(rows) != 0 {
		t.Fatalf("next page %v %v", rows, err)
	}
	bad := api
	bad.RepositoryID = web.RepositoryID
	if ok, err := ledger.MRClaimAuthorized(ctx, bad, multiAPI); ok || err != nil {
		t.Fatalf("mixed checkout %t %v", ok, err)
	}
	auth, rev := mongoMRMainlineAuthority(t, ctx, ledger, issue.AssigneeUserID, "git.example.org", domain.GitPlatformGitLab)
	now := time.Now().UTC()
	merge := deliverystore.MergeCoordinates{ProjectID: 17, SourceSHA: strings.Repeat("a", 40), MergeSHA: strings.Repeat("b", 40)}
	o := deliverystore.MRObservation{State: "merged", Target: "baseline", MergedAt: now.Add(-time.Hour), CheckedAt: now, Merge: merge}
	if err := ledger.RecordMRObservation(ctx, api, multiAPI, o); err != nil {
		t.Fatal(err)
	}
	pending, err := ledger.PendingMRPage(ctx, now.Add(time.Hour), domain.MRDeliveryKey{}, 64)
	if err != nil || len(pending) != 1 || pending[0].Integration.Target != "baseline" || pending[0].Integration.Default != "release" {
		t.Fatalf("child integration %v %v", pending, err)
	}
	o.CheckedAt = now.Add(time.Minute)
	o.Check = deliverystore.MainlineCheck{Authority: rev, Branch: "release", Tip: strings.Repeat("c", 40), Base: merge.MergeSHA, Commit: merge.MergeSHA, FirstParent: strings.Repeat("d", 40), SourceParent: merge.SourceSHA, ObservedNS: o.CheckedAt.Add(time.Second).UnixNano()}
	if err := ledger.RecordMRObservation(ctx, pending[0], multiAPI, o); err != nil {
		t.Fatal(err)
	}
	got, _ := stores.Issues.Issue(issue.ID)
	if got.DeliveryLocked() || len(got.DeliveryMRs) != 1 || got.DeliveryMRs[0].State != "merged" || got.DeliveryMRState == "merged" {
		t.Fatalf("partial %v", got)
	}
	if rows, _, err := ledger.DiscoverMRPage(ctx, "", 64); err != nil || len(rows) != 1 || rows[0] != web {
		t.Fatalf("retry %v %v", rows, err)
	}
	for range 2 {
		if err := ledger.RecordMRPoll(ctx, web, multiWeb, "merged", "main", now, now.Add(2*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	got, _ = stores.Issues.Issue(issue.ID)
	if !got.DeliveryLocked() || len(got.DeliveryMRs) != 2 || got.DeliveryMRURL != web.Row.MRURL || got.DeliveryMRs[1].URL != api.Row.MRURL || got.DeliveryMRs[1].TargetBranch != "baseline" {
		t.Fatalf("aggregate %v", got)
	}
	coverage := func(want int) {
		t.Helper()
		in, err := ledger.BusinessDeliveryInput(ctx, domain.AnalyticsFilter{ProjectIDs: []string{issue.ProjectID}, TimeZone: "UTC"}, issue.AssigneeUserID, false)
		if err != nil || in.Verified == nil || len(in.Verified.Rows) != want || want == 1 && in.Verified.Rows[0].RunID != run.ID {
			t.Fatalf("attribution %v %v", in.Verified, err)
		}
	}
	coverage(1)
	if err := auth.DeleteGitHTTPCredential(ctx, issue.AssigneeUserID, gitHTTPSCredentialID("git.example.org")); err != nil {
		t.Fatal(err)
	}
	coverage(0)
}

func TestMongoMRPollMultiRepositoryIncomplete(t *testing.T) {
	ctx, stores, run, issue := mongoMultiMRFixture(t, true)
	ledger := stores.Deliveries
	claims, _, err := ledger.DiscoverMRPage(ctx, "", 64)
	if err != nil || len(claims) != 1 || claims[0].RepositoryID != "web" {
		t.Fatalf("cross-repository output %v %v", claims, err)
	}
	if _, err := stores.Issues.PatchIssue(issue.ID, func(i *domain.Issue) error { i.RepositoryIDs = []string{"web"}; return nil }); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := ledger.RecordMRPoll(ctx, claims[0], multiWeb, "merged", "main", now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	got, _ := stores.Issues.Issue(issue.ID)
	if got.DeliveryLocked() || got.DeliveryMRState == "merged" || len(got.DeliveryMRs) != 1 {
		t.Fatalf("missing frozen sibling %v", got)
	}
	if _, err := ledger.db.Collection(issueDispatchReceipts).UpdateOne(ctx, bson.M{"run_id": run.ID}, bson.M{"$unset": bson.M{"delivery_bindings": 1}}); err != nil {
		t.Fatal(err)
	}
	if id, err := ledger.confirmedDelivery(ctx, got); err != nil || id.RunID != "" || id.Direct {
		t.Fatalf("legacy receipt attributed %+v %v", id, err)
	}
}

func TestMongoMRPollMultiRepositoryLegacyProjection(t *testing.T) {
	ctx, stores, run, issue := mongoMultiMRFixture(t, false)
	ledger := stores.Deliveries
	claims, _, err := ledger.DiscoverMRPage(ctx, "", 64)
	if err != nil || len(claims) != 2 {
		t.Fatalf("claims %v %v", claims, err)
	}
	now := time.Now().UTC()
	if err := ledger.RecordMRPoll(ctx, claims[0], multiWeb, "merged", "main", now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	// Reproduce an older projection with only the primary ledger entry and
	// no explicit Issue repository list. Even a relayed terminal label is not proof.
	got, err := stores.Issues.PatchIssue(issue.ID, func(i *domain.Issue) error {
		i.RepositoryID, i.RepositoryIDs = "", nil
		i.DeliveryState, i.DeliveryMRState = "merged", "merged"
		i.Status = "done"
		return nil
	})
	if err != nil || !got.DeliveryLocked() || len(got.EffectiveRepositoryIDs()) != 0 || len(got.DeliveryMRs) != 1 {
		t.Fatalf("projection %v %v", got, err)
	}
	receipts := ledger.db.Collection(issueDispatchReceipts)
	for _, change := range []bson.M{
		{"$set": bson.M{"delivery_bindings.1.work_branch": "work/another"}},
		{"$pop": bson.M{"delivery_bindings": 1}},
		{"$unset": bson.M{"delivery_bindings": 1}},
	} {
		if _, err := receipts.UpdateOne(ctx, bson.M{"run_id": run.ID}, change); err != nil {
			t.Fatal(err)
		}
		for _, covered := range []map[string]bool{{"web": true}, {"web": true, "api": true}} {
			if ok, err := ledger.coversDispatchedRepositories(ctx, run.ID, covered); err != nil || ok {
				t.Fatalf("inconsistent receipt %v %v %v", change, covered, err)
			}
		}
		in, err := ledger.BusinessDeliveryInput(ctx, domain.AnalyticsFilter{ProjectIDs: []string{issue.ProjectID}, TimeZone: "UTC"}, issue.AssigneeUserID, false)
		if err != nil || in.Verified == nil || len(in.Verified.Rows) != 0 || in.Verified.UnresolvedGroups != 1 {
			t.Fatalf("legacy attribution %v %v", in.Verified, err)
		}
	}
}

func TestMongoMRPollMultiRepositoryForeignSibling(t *testing.T) {
	ctx, stores, _, issue := mongoMultiMRFixture(t, false)
	ledger := stores.Deliveries
	claims, _, err := ledger.DiscoverMRPage(ctx, "", 64)
	if err != nil || len(claims) != 2 {
		t.Fatalf("claims %v %v", claims, err)
	}
	now := time.Now().UTC()
	if err := ledger.RecordMRPoll(ctx, claims[0], multiWeb, "opened", "main", time.Time{}, now); err != nil {
		t.Fatal(err)
	}
	key := domain.MRDeliveryKey{Project: claims[0].Row.MRProject, IID: claims[0].Row.MRIID}
	if _, err := ledger.db.Collection(mrDeliveryStates).UpdateOne(ctx, idFilter(key), bson.M{"$set": bson.M{"registration_run": "earlier-run"}}); err != nil {
		t.Fatal(err)
	}
	if err := ledger.RecordMRPoll(ctx, claims[1], multiAPI, "merged", "release", now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	got, _ := stores.Issues.Issue(issue.ID)
	if got.DeliveryLocked() || len(got.DeliveryMRs) != 1 || got.DeliveryMRs[0].URL != claims[0].Row.MRURL || got.DeliveryMRs[0].State != "opened" {
		t.Fatalf("mixed Run projection %v", got)
	}
}
