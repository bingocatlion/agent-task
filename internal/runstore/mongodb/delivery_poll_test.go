// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/base64"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/credcrypt"
	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/repositorystore"

	"go.mongodb.org/mongo-driver/v2/event"
)

func dispatchedMRFixture(t *testing.T, remote, link string) (context.Context, *IssuesRepo, *ExecutionStores, domain.Repository, domain.Issue, domain.Run, IssueDispatchIntent, deliverystore.PollClaim) {
	t.Helper()
	f, issues, api, intent := newMongoIssueDispatchFixture(t)
	ctx := f.ctx
	issue, digest := issueDispatchSourceFixture(t, ctx, issues, intent)
	intent.ActorID = issue.AssigneeUserID

	stores, _, err := OpenExecutionStores(ctx, f.runs.db, nil)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := stores.Repositories.SaveRepository(ctx, domain.Repository{ID: "repo", Name: "repo", ProjectID: intent.ProjectID, CloneURL: remote + ".git", DefaultBranch: "main", IntegrateBranch: "develop"}, domain.Repository{}, repositorystore.Actor{UserID: intent.ActorID})
	if err != nil {
		t.Fatal(err)
	}
	run := issueDispatchRunFixture(issue, intent, "mr-run")
	run.Repository = domain.RepositoryContext{RepositoryID: repo.ID, CloneURL: repo.CloneURL, WorkBranch: "work/one", DefaultBranch: repo.DefaultBranch, IntegrateBranch: repo.IntegrateBranch}
	run.Nodes["mr"] = &domain.NodeRun{NodeID: "mr", Status: "pending"}
	result, err := api.CreateIssueDispatchedRun(ctx, IssueDispatchCommand{DispatchIntent: intent, SourceDigest: digest}, run)
	if err != nil {
		t.Fatal(err)
	}
	run = result.Run
	run.Nodes["mr"] = &domain.NodeRun{NodeID: "mr", Status: "succeeded", Attempt: 1}
	run.Status = "succeeded"
	run.Artifacts = []domain.Artifact{{ID: "mr-report", NodeID: "mr", Name: "mr-body", Attempt: 1, Content: remote + link}}
	if err := api.PutRun(run); err != nil {
		t.Fatal(err)
	}
	ledger := stores.Deliveries
	claims, _, err := ledger.DiscoverMRPage(ctx, "", 64)
	if err != nil || len(claims) != 1 || claims[0].Row.RegisteredBy != intent.ActorID || claims[0].WorkBranch != "work/one" {
		t.Fatalf("discovery %+v %v", claims, err)
	}
	return ctx, issues, stores, repo, issue, run, intent, claims[0]
}

func TestMongoMRPollDispatchedRunnerEvidence(t *testing.T) {
	ctx, issues, stores, repo, issue, run, intent, c := dispatchedMRFixture(t, "https://git.example.org/team/repo", "/-/merge_requests/8")
	const remote = "https://git.example.org/team/repo"
	ledger := stores.Deliveries
	if ok, err := ledger.MRClaimAuthorized(ctx, c, remote); err != nil || !ok {
		t.Fatalf("dispatch authorization %t %v", ok, err)
	}
	other := c
	other.Row.RegisteredBy++
	if ok, err := ledger.MRClaimAuthorized(ctx, other, remote); err != nil || ok {
		t.Fatalf("wrong principal %t %v", ok, err)
	}
	if ok, err := ledger.MRClaimAuthorized(ctx, c, remote+"2"); err != nil || ok {
		t.Fatalf("wrong repository %t %v", ok, err)
	}
	now := time.Now().UTC()
	if err := ledger.RecordMRPoll(ctx, c, remote, "opened", "main", time.Time{}, now); err != nil {
		t.Fatal(err)
	}
	if rows, _, err := ledger.DiscoverMRPage(ctx, "", 64); err != nil || len(rows) != 0 {
		t.Fatalf("rediscovered %+v %v", rows, err)
	}
	if rows, err := ledger.PendingMRPage(ctx, now, domain.MRDeliveryKey{}, 64); err != nil || len(rows) != 0 {
		t.Fatalf("fresh %+v %v", rows, err)
	}
	rows, err := ledger.PendingMRPage(ctx, now.Add(time.Minute), domain.MRDeliveryKey{}, 64)
	if err != nil || len(rows) != 1 {
		t.Fatalf("stale %+v %v", rows, err)
	}
	key := domain.MRDeliveryKey{Project: c.Row.MRProject, IID: 8}
	if err := ledger.RecordMRState(ctx, key, "reopened", "develop", time.Time{}, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := ledger.RecordMRPoll(ctx, rows[0], remote, "merged", "main", now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	states, err := ledger.LookupMRDeliveryStates(ctx, []domain.MRDeliveryKey{key})
	if err != nil || states[key].State != "reopened" {
		t.Fatalf("stale write %+v %v", states, err)
	}
	if got, _ := issues.Issue(issue.ID); got.DeliveryLocked() || got.DeliveryMRState != "opened" || got.DeliveryMRURL != c.Row.MRURL {
		t.Fatalf("stale response changed Issue: %+v", got)
	}
	rows, err = ledger.PendingMRPage(ctx, now.Add(2*time.Hour), domain.MRDeliveryKey{}, 64)
	if err != nil || len(rows) != 1 {
		t.Fatalf("newer poll %+v %v", rows, err)
	}
	at := now.Add(2 * time.Hour)
	if err := ledger.RecordMRPoll(ctx, rows[0], remote, "merged", "refs/heads/main", now, at); err != nil {
		t.Fatal(err)
	}
	got, _ := issues.Issue(issue.ID)
	if !got.DeliveryLocked() || got.Status != "done" || got.DeliveryMRState != "merged" || !got.DeliveryUpdatedAt.Equal(at) || got.AutomationState != "ignored" || got.CompletedAt.IsZero() || got.DeliveryMRs[0].TargetBranch != "main" {
		t.Fatalf("native Runner delivery: %+v", got)
	}

	// Only a provider-confirmed native Run participates in delivered counts.
	// This fixture intentionally polls in the future: weekly attribution still
	// uses the actual Run end, not the poll, Issue completion or merge date.
	filter := domain.AnalyticsFilter{ProjectIDs: []string{issue.ProjectID}, TimeZone: "UTC"}
	input, err := ledger.BusinessDeliveryInput(ctx, filter, intent.ActorID, false)
	if err != nil || input.Verified == nil || len(input.Verified.Rows) != 1 || input.Verified.UnresolvedGroups != 0 {
		t.Fatalf("native coverage %+v %v", input.Verified, err)
	}
	delivered := input.Verified.Rows[0]
	if delivered.RunID != run.ID || delivered.IssueID != issue.ID || delivered.UserID != strconv.FormatInt(intent.ActorID, 10) || delivered.LastRunAt.IsZero() || !delivered.LastRunAt.Before(at) {
		t.Fatalf("native attribution %+v", delivered)
	}
	var report domain.BusinessDomainReport
	if err := input.PopulateDelivery(&report); err != nil || len(report.BusinessDomains) != 1 || report.BusinessDomains[0].Delivered != 1 || report.Summary.WeeklyDeliveredIssues != 1 || report.Summary.WeeklyActiveContributors != 1 || report.Summary.WeeklyThroughputPerUser != 1 {
		t.Fatalf("confirmed delivery groups %+v summary %+v err %v", report.BusinessDomains, report.Summary, err)
	}
	// A stale displayed label cannot survive a changed branch definition
	// without proof that the original work reached the new default.
	manager := repositorystore.Actor{UserID: intent.ActorID}
	moved := repo
	moved.DefaultBranch = "release"
	moved, err = stores.Repositories.SaveRepository(ctx, moved, repo, manager)
	if err != nil {
		t.Fatal(err)
	}
	ambiguous, err := ledger.BusinessDeliveryInput(ctx, filter, intent.ActorID, false)
	if err != nil || ambiguous.Verified == nil || len(ambiguous.Verified.Rows) != 0 || ambiguous.Verified.UnresolvedGroups != 1 {
		t.Fatalf("changed branch evidence %+v %v", ambiguous.Verified, err)
	}
	if _, err := stores.Repositories.SaveRepository(ctx, repo, moved, manager); err != nil {
		t.Fatal(err)
	}
	// Replacing the authoritative observation with an unverified import cannot
	// retain the count through the old Issue lock or a displayed merged label.
	if err := ledger.RecordMRState(ctx, key, "merged", "main", now, at.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	changed, err := ledger.BusinessDeliveryInput(ctx, filter, intent.ActorID, false)
	if err != nil || changed.Verified == nil || len(changed.Verified.Rows) != 0 || changed.Verified.UnresolvedGroups != 1 {
		t.Fatalf("unverified coverage %+v %v", changed.Verified, err)
	}
	if err := changed.PopulateDelivery(&report); err != nil || len(report.BusinessDomains) != 1 || report.BusinessDomains[0].Delivered != 0 || report.Summary.WeeklyDeliveredIssues != 0 || report.Summary.WeeklyThroughputPerUser != 0 {
		t.Fatalf("stale delivery %+v %v", report.BusinessDomains, err)
	}

}

func TestMongoMRHostCredentialRequiresExactPlatformAndOwner(t *testing.T) {
	ctx, _, store, alice, bob := mongoGitHTTPSFixture(t)
	const host = "git.example.org"
	const platform = domain.GitPlatformGitLab
	secret := domain.GitHTTPCredentialSecret{GitHTTPCredential: domain.GitHTTPCredential{Name: "fixture", Platform: platform, Host: host}, Token: "fixture-only"}
	if err := store.SaveGitHTTPCredential(ctx, alice, "", secret); err != nil {
		t.Fatal(err)
	}
	check := func(user int64, kind string, want bool) {
		t.Helper()
		cred, ok, err := store.MRHostCredential(ctx, user, host, kind)
		if err != nil || ok != want || (cred.Token == secret.Token) != want {
			t.Fatalf("credential match %t want %t err %v", ok, want, err)
		}
	}
	check(alice, platform, false)
	if err := store.CreatePlatformGitHTTPSHost(ctx, &gitcredentialstore.HTTPSHost{Host: host, Platform: platform, Addresses: []netip.Addr{netip.MustParseAddr("10.0.0.8")}}); err != nil {
		t.Fatal(err)
	}
	check(alice, platform, true)
	check(bob, platform, false)
	check(alice, domain.GitPlatformGitHub, false)
}

func TestMongoMRPollConcurrentScopeChange(t *testing.T) {
	for _, change := range []string{"revoke", "repository", "issue"} {
		t.Run(change, func(t *testing.T) {
			var armed, preflight atomic.Bool
			var writes atomic.Int64
			entered, resume := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(resume) })
			defer release()
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, cmd *event.CommandStartedEvent) {
				switch cmd.CommandName {
				case "findAndModify", "insert", "update", "delete":
					if preflight.Load() {
						writes.Add(1)
					}
				}
				if cmd.CommandName != "findAndModify" || cmd.Command.Lookup("findAndModify").StringValue() != issueEntries || !armed.CompareAndSwap(true, false) {
					return
				}
				close(entered)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}}
			ctx, runs := testRepo(t, monitor)
			stores, _, err := OpenExecutionStores(ctx, runs.db, nil)
			if err != nil {
				t.Fatal(err)
			}
			const owner, actor = int64(70), int64(71)
			const remote = "https://git.example.org/team/repo"
			for _, id := range []string{"one", "two"} {
				if err := stores.Projects.PutProject(domain.Project{ID: id, OwnerID: owner, Members: []domain.ProjectMember{{UserID: actor, Role: domain.ProjectRoleMember}}}); err != nil {
					t.Fatal(err)
				}
			}
			manager := repositorystore.Actor{UserID: owner}
			repo, err := stores.Repositories.SaveRepository(ctx, domain.Repository{ID: "repo", Name: "repo", ProjectID: "one", CloneURL: remote + ".git"}, domain.Repository{}, manager)
			if err != nil {
				t.Fatal(err)
			}
			if err := stores.Issues.PutIssue(domain.Issue{ID: "issue", ProjectID: "one", Status: "todo", Title: "work"}); err != nil {
				t.Fatal(err)
			}
			mr := deliverystore.ConversationMR{DeliveryMR: domain.DeliveryMR{Project: "gitlab:git.example.org/team/repo", IID: 8, URL: remote + "/-/merge_requests/8", RepositoryID: repo.ID}, RegisteredBy: actor}
			ledger := stores.Deliveries
			keys, err := ledger.RegisterConversationMRs(ctx, "one", "issue", []deliverystore.ConversationMR{mr})
			if err != nil || len(keys) != 1 {
				t.Fatalf("register %v %v", keys, err)
			}
			now := time.Now().UTC()
			rows, err := ledger.PendingMRPage(ctx, now, domain.MRDeliveryKey{}, 64)
			if err != nil || len(rows) != 1 {
				t.Fatalf("pending %+v %v", rows, err)
			}
			preflight.Store(true)
			ok, err := ledger.MRClaimAuthorized(ctx, rows[0], remote)
			preflight.Store(false)
			if err != nil || !ok || writes.Load() != 0 {
				t.Fatalf("preflight authorized=%v writes=%d err=%v", ok, writes.Load(), err)
			}
			done := make(chan error, 1)
			armed.Store(true)
			go func() { done <- ledger.RecordMRPoll(ctx, rows[0], remote, "merged", "main", now, now.Add(time.Second)) }()
			select {
			case <-entered:
			case err := <-done:
				t.Fatalf("observation skipped write fence: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			// The observation has already read the old snapshot. Commit the scope
			// change before it acquires any write guards.
			switch change {
			case "revoke":
				project, ok := stores.Projects.Project("one")
				if !ok {
					t.Fatal("missing project")
				}
				project.Members = []domain.ProjectMember{}
				if err := stores.Projects.PutProject(project); err != nil {
					t.Fatal(err)
				}
			case "repository":
				moved := repo
				moved.ProjectID = "two"
				if _, err := stores.Repositories.SaveRepository(ctx, moved, repo, manager); err != nil {
					t.Fatal(err)
				}
			case "issue":
				issue, ok := stores.Issues.Issue("issue")
				if !ok {
					t.Fatal("missing issue")
				}
				issue.ProjectID = "two"
				if err := stores.Issues.PutIssue(issue); err != nil {
					t.Fatal(err)
				}
			}
			release()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			states, err := ledger.LookupMRDeliveryStates(ctx, keys)
			if err != nil || states[keys[0]].State != "unknown" || !states[keys[0]].CheckedAt.IsZero() {
				t.Fatalf("scope changed during poll: %+v %v", states, err)
			}
		})
	}
}

func TestMongoMRPollGitLabMainline(t *testing.T) {
	testMongoMRMainline(t, "git.example.org", domain.GitPlatformGitLab, "/-/merge_requests/8")
}

func TestMongoMRPollGitHubMainline(t *testing.T) {
	for _, host := range []string{"github.com", "ghe.example.org"} {
		t.Run(host, func(t *testing.T) { testMongoMRMainline(t, host, domain.GitPlatformGitHub, "/pull/8") })
	}
}

func testMongoMRMainline(t *testing.T, host, platform, link string) {
	t.Helper()
	remote := "https://" + host + "/team/repo"
	ctx, issues, stores, repo, issue, run, intent, c := dispatchedMRFixture(t, remote, link)
	ledger := stores.Deliveries
	owner := intent.ActorID
	auth, revision := mongoMRMainlineAuthority(t, ctx, ledger, owner, host, platform)
	now := time.Now().UTC()
	merge := deliverystore.MergeCoordinates{ProjectID: 17, SourceSHA: strings.Repeat("a", 40), MergeSHA: strings.Repeat("b", 40)}
	o := deliverystore.MRObservation{State: "merged", Target: "develop", MergedAt: now.Add(-time.Hour), CheckedAt: now, Merge: merge}
	record := func(claim deliverystore.PollClaim, obs deliverystore.MRObservation) {
		t.Helper()
		if err := ledger.RecordMRObservation(ctx, claim, remote, obs); err != nil {
			t.Fatal(err)
		}
	}
	pending := func() deliverystore.PollClaim {
		t.Helper()
		rows, err := ledger.PendingMRPage(ctx, now.Add(time.Hour), domain.MRDeliveryKey{}, 64)
		if err != nil || len(rows) != 1 || rows[0].Integration.Merge != merge || rows[0].Row.TargetBranch != "develop" || !rows[0].Row.MergedAt.Equal(o.MergedAt) {
			t.Fatalf("integration queue %+v %v", rows, err)
		}
		return rows[0]
	}
	coverage := func(want int) {
		t.Helper()
		input, err := ledger.BusinessDeliveryInput(ctx, domain.AnalyticsFilter{ProjectIDs: []string{issue.ProjectID}, TimeZone: "UTC"}, owner, false)
		if err != nil || input.Verified == nil || len(input.Verified.Rows) != want || input.Verified.UnresolvedGroups != 1-want || want == 1 && input.Verified.Rows[0].RunID != run.ID {
			t.Fatalf("coverage %+v want %d err %v", input.Verified, want, err)
		}
	}
	record(c, o)
	c = pending()
	if got, _ := issues.Issue(issue.ID); got.DeliveryLocked() || got.DeliveryMRState != "integrated" {
		t.Fatalf("premature completion %+v", got)
	}
	coverage(0)
	check := func(min int, base string) deliverystore.MRObservation {
		obs := o
		obs.CheckedAt = now.Add(time.Duration(min) * time.Minute)
		obs.Check = deliverystore.MainlineCheck{Authority: revision, Branch: "main", Tip: strings.Repeat("c", 40), Base: base, Commit: merge.MergeSHA, FirstParent: strings.Repeat("d", 40), SourceParent: merge.SourceSHA, ObservedNS: obs.CheckedAt.Add(time.Second).UnixNano()}
		return obs
	}
	good := check(2, merge.MergeSHA)
	for _, change := range []func(*deliverystore.MRObservation){
		func(x *deliverystore.MRObservation) { x.Merge.SourceSHA = x.Check.Tip },
		func(x *deliverystore.MRObservation) { x.Check.SourceParent = x.Check.Tip },
		func(x *deliverystore.MRObservation) { x.Check.Commit = x.Check.Tip },
		func(x *deliverystore.MRObservation) { x.Check.Branch = "release" },
		func(x *deliverystore.MRObservation) { x.Check.Authority.Approval = "another" },
		func(x *deliverystore.MRObservation) { x.MergedAt = now },
		func(x *deliverystore.MRObservation) { x.Target = "main" },
		func(x *deliverystore.MRObservation) { x.State = "closed" },
	} {
		bad := good
		change(&bad)
		record(c, bad)
		if pending() != c {
			t.Fatal("mismatched proof changed ledger")
		}
	}
	manager := repositorystore.Actor{UserID: owner}
	moved := repo
	moved.DefaultBranch = "release"
	moved, err := stores.Repositories.SaveRepository(ctx, moved, repo, manager)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := ledger.MRClaimAuthorized(ctx, c, remote); err != nil || ok {
		t.Fatalf("moved branch authorized %t %v", ok, err)
	}
	record(c, good)
	if pending() != c {
		t.Fatal("moved branch accepted")
	}
	if _, err := stores.Repositories.SaveRepository(ctx, repo, moved, manager); err != nil {
		t.Fatal(err)
	}
	record(c, check(1, strings.Repeat("d", 40)))
	record(c, good) // Response obtained before a newer ledger version.
	coverage(0)
	c = pending()
	record(c, good)
	record(c, good)
	got, _ := issues.Issue(issue.ID)
	if !got.DeliveryLocked() || got.Status != "done" || got.DeliveryMRState != "merged" || got.DeliveryMRs[0].TargetBranch != "develop" || got.DeliveryUpdatedAt.UnixNano() != good.Check.ObservedNS {
		t.Fatalf("landing %+v", got)
	}
	coverage(1)
	c = pending()
	key := domain.MRDeliveryKey{Project: c.Row.MRProject, IID: c.Row.MRIID}
	if err := ledger.RecordMRState(ctx, key, "reopened", "develop", time.Time{}, c.Row.CheckedAt); err != nil {
		t.Fatal(err)
	}
	if pending() != c {
		t.Fatal("equal-time observation replaced proof")
	}
	coverage(1)
	record(c, check(3, strings.Repeat("d", 40)))
	coverage(0)
	if got, _ := issues.Issue(issue.ID); !got.DeliveryLocked() || got.DeliveryMRState != "merged" {
		t.Fatal("historical delivery lost")
	}
	c = pending()
	record(c, check(4, merge.MergeSHA))
	coverage(1)
	c = pending()
	if err := auth.DeleteGitHTTPCredential(ctx, owner, gitHTTPSCredentialID(host)); err != nil {
		t.Fatal(err)
	}
	record(c, check(5, merge.MergeSHA))
	if pending() != c {
		t.Fatal("revoked response changed ledger")
	}
	coverage(0)
	if err := ledger.RecordMRState(ctx, key, "reopened", "develop", time.Time{}, now.Add(6*time.Minute)); err != nil {
		t.Fatal(err)
	}
	record(c, check(7, merge.MergeSHA))
	states, err := ledger.LookupMRDeliveryStates(ctx, []domain.MRDeliveryKey{key})
	if err != nil || states[key].State != "reopened" {
		t.Fatalf("superseding row %+v %v", states, err)
	}
}

func mongoMRMainlineAuthority(t *testing.T, ctx context.Context, ledger *DeliveryRepo, owner int64, host, platform string) (*GitHTTPSRepo, deliverystore.HostRevision) {
	t.Helper()
	if _, err := ledger.db.Collection(accountEntries).InsertOne(ctx, accountDoc{ID: owner, CanonicalLogin: "mainline-owner", LoginName: "mainline-owner"}); err != nil {
		t.Fatal(err)
	}
	keys, err := credcrypt.Parse("git-fixture:" + base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32))))
	if err != nil {
		t.Fatal(err)
	}
	auth, err := OpenGitHTTPSRepo(ctx, ledger.db, keys)
	if err != nil {
		t.Fatal(err)
	}
	secret := domain.GitHTTPCredentialSecret{GitHTTPCredential: domain.GitHTTPCredential{Name: "fixture", Platform: platform, Host: host}, Token: "fixture-only"}
	if err := auth.SaveGitHTTPCredential(ctx, owner, "", secret); err != nil {
		t.Fatal(err)
	}
	if host != "github.com" {
		if _, err := auth.MRHostRevision(ctx, owner, host, platform); err == nil {
			t.Fatal("unapproved host")
		}
		if err := auth.CreatePlatformGitHTTPSHost(ctx, &gitcredentialstore.HTTPSHost{Host: host, Platform: platform, Addresses: []netip.Addr{netip.MustParseAddr("10.0.0.8")}}); err != nil {
			t.Fatal(err)
		}
	}
	revision, err := auth.MRHostRevision(ctx, owner, host, platform)
	if err != nil {
		t.Fatal(err)
	}
	return auth, revision
}
