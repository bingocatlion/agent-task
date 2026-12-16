// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"testing"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const reconciliationRemote = "https://git.example.org/team/repo"

func mongoReconcileFixture(t *testing.T, def string, n int) (context.Context, *ExecutionStores, []deliverystore.PollClaim) {
	t.Helper()
	ctx, stores, _ := mongoDeliveryFixture(t)
	repo, err := stores.Repositories.SaveRepository(ctx, domain.Repository{ID: "repo", Name: "repo", ProjectID: "one", CloneURL: reconciliationRemote + ".git", DefaultBranch: def, IntegrateBranch: "baseline"}, domain.Repository{}, repositorystore.Actor{UserID: 19})
	if err != nil {
		t.Fatal(err)
	}
	const project = "gitlab:git.example.org/team/repo"
	var mrs []deliverystore.ConversationMR
	for i := 1; i <= n; i++ {
		mrs = append(mrs, deliverystore.ConversationMR{RegisteredBy: 19, DeliveryMR: domain.DeliveryMR{RepositoryID: repo.ID, Project: project, IID: i, URL: domain.GongfengMRURL(project, i), State: "opened"}})
	}
	if keys, err := stores.Deliveries.RegisterConversationMRs(ctx, "one", "issue-one", mrs); err != nil || len(keys) != n {
		t.Fatalf("register %v %v", keys, err)
	}
	claims, err := stores.Deliveries.PendingMRPage(ctx, time.Now(), domain.MRDeliveryKey{}, 64)
	if err != nil || len(claims) != n {
		t.Fatalf("poll candidates %v %v", claims, err)
	}
	return ctx, stores, claims
}

func TestMongoMRPollClassifiesSelectedRepository(t *testing.T) {
	for _, tc := range []struct{ def, target, want string }{
		{"release", "refs/heads/release", "merged"},
		{"release", "baseline", "integrated"},
		{"release", "main", "integrated"},
		{"release", "", "unknown"},
		{"", "main", "unknown"},
	} {
		t.Run(tc.def+"-"+tc.target, func(t *testing.T) {
			ctx, stores, claims := mongoReconcileFixture(t, tc.def, 1)
			at := time.Now().UTC()
			if err := stores.Deliveries.RecordMRPoll(ctx, claims[0], reconciliationRemote, "merged", tc.target, at.Add(-time.Minute), at); err != nil {
				t.Fatal(err)
			}
			got, _ := stores.Issues.Issue("issue-one")
			if got.DeliveryMRState != tc.want || got.DeliveryLocked() != (tc.want == "merged") || (got.Status == "done") != got.DeliveryLocked() {
				t.Fatalf("classification %+v", got)
			}
			raw, err := stores.Deliveries.BusinessMREvidence(ctx, []string{"one"})
			if err != nil || len(raw) != 1 || raw[0].State != "merged" || raw[0].TargetBranch != domain.NormalizeBranchName(tc.target) {
				t.Fatalf("raw evidence %v %v", raw, err)
			}
		})
	}
}

func TestMongoMRPollRequiresVerifiedSiblings(t *testing.T) {
	ctx, stores, claims := mongoReconcileFixture(t, "main", 2)
	ledger := stores.Deliveries
	now := time.Now().UTC()
	// Neither a client label nor an unverified terminal import is sufficient.
	_, err := stores.Issues.PatchIssue("issue-one", func(issue *domain.Issue) error {
		issue.SetDeliveryMRState(claims[1].Row.MRURL, "merged")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	key := domain.MRDeliveryKey{Project: claims[1].Row.MRProject, IID: claims[1].Row.MRIID}
	if err := ledger.RecordMRState(ctx, key, "merged", "main", now, now); err != nil {
		t.Fatal(err)
	}
	if err := ledger.RecordMRPoll(ctx, claims[0], reconciliationRemote, "merged", "main", now, now); err != nil {
		t.Fatal(err)
	}
	if got, _ := stores.Issues.Issue("issue-one"); got.DeliveryLocked() || got.DeliveryMRState == "merged" || got.Status != "in_review" {
		t.Fatalf("unconfirmed sibling locked Issue %+v", got)
	}
	rows, err := ledger.PendingMRPage(ctx, now.Add(time.Minute), domain.MRDeliveryKey{}, 64)
	if err != nil || len(rows) != 1 || rows[0].Row.MRIID != key.IID {
		t.Fatalf("terminal recheck %v %v", rows, err)
	}
	if err := ledger.RecordMRPoll(ctx, rows[0], reconciliationRemote, "opened", "main", time.Time{}, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if got, _ := stores.Issues.Issue("issue-one"); got.DeliveryLocked() || got.DeliveryMRState != "opened" {
		t.Fatalf("open sibling locked Issue %+v", got)
	}
	rows, err = ledger.PendingMRPage(ctx, now.Add(2*time.Minute), domain.MRDeliveryKey{}, 64)
	if err != nil || len(rows) != 1 {
		t.Fatalf("refresh %v %v", rows, err)
	}
	if err := ledger.RecordMRPoll(ctx, rows[0], reconciliationRemote, "merged", "main", now, now.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if got, _ := stores.Issues.Issue("issue-one"); !got.DeliveryLocked() || got.Status != "done" || got.DeliveryMRState != "merged" || len(got.DeliveryMRs) != 2 {
		t.Fatalf("complete delivery %+v", got)
	}
}

func TestMongoMRPollPreservesHumanDecisions(t *testing.T) {
	for _, decision := range []string{"reopened", "closed", "promoted"} {
		t.Run(decision, func(t *testing.T) {
			ctx, stores, claims := mongoReconcileFixture(t, "main", 1)
			target := "main"
			previous, err := stores.Issues.PatchIssue("issue-one", func(issue *domain.Issue) error {
				switch decision {
				case "reopened":
					issue.DeliveryState = "reopened"
					issue.Status = "todo"
				case "closed":
					issue.Status = "closed"
					issue.CloseSource = "manual"
				case "promoted":
					issue.DeliveryState = "merged"
					issue.Status = "done"
					issue.SetDeliveryMRState(claims[0].Row.MRURL, "merged")
					target = "baseline"
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC()
			if err := stores.Deliveries.RecordMRPoll(ctx, claims[0], reconciliationRemote, "merged", target, now, now); err != nil {
				t.Fatal(err)
			}
			got, _ := stores.Issues.Issue("issue-one")
			if got.Status != previous.Status || got.DeliveryState != previous.DeliveryState || got.DeliveryMRState != previous.DeliveryMRState || !got.UpdatedAt.Equal(previous.UpdatedAt) {
				t.Fatalf("decision overwritten %+v", got)
			}
		})
	}
}

func TestMongoMRPollIssueWriteRollback(t *testing.T) {
	ctx, stores, claims := mongoReconcileFixture(t, "main", 1)
	ledger := stores.Deliveries
	// The Issue lock increments write_guard. Only the final replacement omits
	// it, so a validation error here occurs after writing the host observation.
	command := bson.D{{Key: "collMod", Value: issueEntries}, {Key: "validator", Value: bson.M{"write_guard": bson.M{"$exists": true}}}}
	if err := ledger.db.RunCommand(ctx, command).Err(); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	var rejected mongo.ServerError
	if err := ledger.RecordMRPoll(ctx, claims[0], reconciliationRemote, "merged", "main", now, now); !errors.As(err, &rejected) || !rejected.HasErrorCode(121) {
		t.Fatalf("expected failure in Issue replacement: %v", err)
	}
	rows, err := ledger.BusinessMREvidence(ctx, []string{"one"})
	if err != nil || len(rows) != 1 || rows[0].State != "unknown" || !rows[0].CheckedAt.IsZero() {
		t.Fatalf("partial MR write %v %v", rows, err)
	}
	if got, _ := stores.Issues.Issue("issue-one"); got.DeliveryLocked() || got.Status != "in_review" {
		t.Fatalf("partial Issue write %+v", got)
	}
}

func TestMongoMRPollRejectsMovedSiblingRepository(t *testing.T) {
	ctx, stores, claims := mongoReconcileFixture(t, "main", 1)
	actor := repositorystore.Actor{UserID: 19}
	const remote = "https://git.example.org/team/second"
	repo, err := stores.Repositories.SaveRepository(ctx, domain.Repository{ID: "second", Name: "second", ProjectID: "one", CloneURL: remote + ".git", DefaultBranch: "release"}, domain.Repository{}, actor)
	if err != nil {
		t.Fatal(err)
	}
	const project = "gitlab:git.example.org/team/second"
	mr := deliverystore.ConversationMR{RegisteredBy: 19, DeliveryMR: domain.DeliveryMR{RepositoryID: repo.ID, Project: project, IID: 11, URL: domain.GongfengMRURL(project, 11), State: "opened"}}
	ledger := stores.Deliveries
	if _, err := ledger.RegisterConversationMRs(ctx, "one", "issue-one", []deliverystore.ConversationMR{mr}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	rows, err := ledger.PendingMRPage(ctx, now, domain.MRDeliveryKey{}, 64)
	if err != nil || len(rows) != 2 {
		t.Fatalf("poll candidates %v %v", rows, err)
	}
	for _, row := range rows {
		if row.RepositoryID == repo.ID {
			if err := ledger.RecordMRPoll(ctx, row, remote, "merged", "release", now, now); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got, _ := stores.Issues.Issue("issue-one"); got.DeliveryLocked() || len(got.DeliveryMRs) != 2 || got.DeliveryMRs[1].State != "merged" {
		t.Fatalf("second repository branch evidence %+v", got)
	}
	moved := repo
	moved.ProjectID = "two"
	if _, err := stores.Repositories.SaveRepository(ctx, moved, repo, actor); err != nil {
		t.Fatal(err)
	}
	if err := ledger.RecordMRPoll(ctx, claims[0], reconciliationRemote, "merged", "main", now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if got, _ := stores.Issues.Issue("issue-one"); got.DeliveryLocked() || got.DeliveryMRState == "merged" || got.Status != "in_review" {
		t.Fatalf("moved sibling completed Issue %+v", got)
	}
}
