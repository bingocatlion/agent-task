// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"slices"
	"testing"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"gorm.io/gorm"
)

func TestConversationMRStorageContract(t *testing.T) {
	for _, fixture := range []struct {
		name string
		open func(*testing.T) func() (*Store, error)
	}{
		{"sqlite", openSQLiteContractFixture},
		{"mysql", func(t *testing.T) func() (*Store, error) {
			return openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_MYSQL_CONVERSATION_MR_DSN")
		}},
		{"postgres", func(t *testing.T) func() (*Store, error) {
			return openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_POSTGRES_CONVERSATION_MR_DSN")
		}},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			open := fixture.open(t)
			writer, err := open()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(writer.Close)
			peer, err := open()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(peer.Close)
			t.Run("legacy_and_scope", func(t *testing.T) {
				testLegacyConversationMRRegistration(t, writer, peer)
			})
			t.Run("competing_issue_claims", func(t *testing.T) {
				testCompetingConversationMRRegistration(t, writer, peer)
			})
			t.Run("issue_write_rollback", func(t *testing.T) {
				testConversationMRRegistrationRollback(t, writer, peer)
			})
		})
	}
}

func testLegacyConversationMRRegistration(t *testing.T, writer, peer *Store) {
	t.Helper()
	ctx := t.Context()
	issue := domain.Issue{
		ID: "mr-legacy-issue", ProjectID: "mr-test-project", Status: "todo", Title: "Existing issue",
		DeliveryMRURL: domain.GongfengMRURL("legacy/team", 1), DeliveryMRState: "integrated",
		DeliveryState: "integrated", Operations: []domain.IssueOperation{{Action: "create", Actor: "legacy"}},
	}
	if err := writer.PutIssue(issue); err != nil {
		t.Fatal(err)
	}
	originalRegistrant := int64(101)
	at := time.Date(2025, 12, 10, 14, 0, 0, 0, time.UTC)
	legacyRow := mrDeliveryStateRow{
		MRProject: "legacy/team", MRIID: 2, MRURL: "/legacy/url", State: "merged", TargetBranch: "master",
		RegisteredBy: &originalRegistrant, MergedAt: &at, CheckedAt: &at, Created: &at,
	}
	baselineRow := mrDeliveryStateRow{MRProject: "legacy/team", MRIID: 3, IssueID: domain.BaselinePromoteIssueID}
	foreignRow := mrDeliveryStateRow{MRProject: "legacy/team", MRIID: 4, IssueID: "different-project-issue"}
	if err := writer.DB.Create(&[]mrDeliveryStateRow{legacyRow, baselineRow, foreignRow}).Error; err != nil {
		t.Fatal(err)
	}
	open := conversationContractMR("legacy/team", 5, 102)
	legacy := conversationContractMR("legacy/team", 2, 103)
	baseline := conversationContractMR("legacy/team", 3, 103)
	foreign := conversationContractMR("legacy/team", 4, 103)
	mrs := []deliverystore.ConversationMR{open, baseline, legacy, open, foreign}
	keys := []domain.MRDeliveryKey{
		{Project: "legacy/team", IID: 5}, {Project: "legacy/team", IID: 2},
		{Project: "legacy/team", IID: 3}, {Project: "legacy/team", IID: 4},
	}
	var store deliverystore.Conversation = writer.DeliveryRepo
	if got, err := store.RegisterConversationMRs(ctx, "wrong-project", issue.ID, mrs); !errors.Is(err, issuestore.ErrIssueScopeChanged) || len(got) != 0 {
		t.Fatalf("cross-project claim returned %v, %v", got, err)
	}
	if got, err := store.RegisterConversationMRs(ctx, issue.ProjectID, "missing-issue", mrs); !errors.Is(err, issuestore.ErrIssueNotFound) || len(got) != 0 {
		t.Fatalf("missing issue claim returned %v, %v", got, err)
	}
	if states, err := store.LookupMRDeliveryStates(ctx, keys); err != nil || len(states) != 3 || states[keys[1]].IssueID != "" {
		t.Fatalf("invalid scope changed tracker rows: %+v, %v", states, err)
	}
	if got, err := store.RegisterConversationMRs(ctx, issue.ProjectID, issue.ID, mrs); err != nil || !slices.Equal(got, keys[:2]) {
		t.Fatalf("batch registration returned %v, %v", got, err)
	}
	states, err := peer.LookupMRDeliveryStates(ctx, keys)
	if err != nil {
		t.Fatal(err)
	}
	if state := states[keys[0]]; state.IssueID != issue.ID || state.State != "unknown" || state.RegisteredBy != 102 || state.MRURL != open.URL {
		t.Fatalf("new row did not keep tracker defaults and registrant: %+v", state)
	}
	if state := states[keys[1]]; state.IssueID != issue.ID || state.State != "merged" || state.TargetBranch != "master" ||
		state.RegisteredBy != originalRegistrant || state.MRURL != legacy.URL || !state.CheckedAt.Equal(at) ||
		!state.MergedAt.Equal(at) || !state.CreatedAt.Equal(at) {
		t.Fatalf("existing tracker row lost data: %+v", state)
	}
	if states[keys[2]].IssueID != domain.BaselinePromoteIssueID || states[keys[2]].RegisteredBy != 0 ||
		states[keys[3]].IssueID != foreignRow.IssueID || states[keys[3]].RegisteredBy != 0 {
		t.Fatalf("another delivery's tracking was changed: %+v", states)
	}
	got, ok := peer.Issue(issue.ID)
	list := got.DeliveryMRList()
	if !ok || got.Status != "in_review" || got.ProjectID != issue.ProjectID || got.Title != issue.Title ||
		got.DeliveryMRURL != issue.DeliveryMRURL || len(got.Operations) != 1 || got.Operations[0].Actor != "legacy" ||
		len(list) != 3 || list[0].URL != issue.DeliveryMRURL || list[0].State != "integrated" ||
		list[1] != open.DeliveryMR || list[2] != legacy.DeliveryMR ||
		got.RepositoryID != open.RepositoryID || !slices.Equal(got.RepositoryIDs, []string{open.RepositoryID}) {
		t.Fatalf("legacy requirement or delivery order changed: %+v, %+v", got, list)
	}
	open.RegisteredBy = 104
	if again, err := peer.RegisterConversationMRs(ctx, issue.ProjectID, issue.ID, []deliverystore.ConversationMR{open}); err != nil || len(again) != 0 {
		t.Fatalf("repeat registration returned %v, %v", again, err)
	}
	if again, err := store.LookupMRDeliveryStates(ctx, keys[:1]); err != nil || again[keys[0]].RegisteredBy != 102 {
		t.Fatalf("repeat registration changed the first registrant: %+v, %v", again, err)
	}
}

func testCompetingConversationMRRegistration(t *testing.T, writer, peer *Store) {
	t.Helper()
	const projectID = "mr-test-project"
	issues := []domain.Issue{
		{ID: "mr-competing-a", ProjectID: projectID, Status: "todo"},
		{ID: "mr-competing-b", ProjectID: projectID, Status: "todo"},
	}
	for _, issue := range issues {
		if err := writer.PutIssue(issue); err != nil {
			t.Fatal(err)
		}
	}
	const repoProject = "explicit/race"
	// Starting with a historical issue-less row also checks writer contention
	// on a pre-existing key.
	if err := writer.EnsureMRDeliveryState(repoProject, 7, "", ""); err != nil {
		t.Fatal(err)
	}
	type result struct {
		issue domain.Issue
		user  int64
		keys  []domain.MRDeliveryKey
		err   error
	}
	start, results := make(chan struct{}), make(chan result, 2)
	ctx := t.Context()
	for i, store := range []deliverystore.Conversation{writer.DeliveryRepo, peer.DeliveryRepo} {
		go func() {
			<-start
			user := int64(i + 1)
			keys, err := store.RegisterConversationMRs(ctx, projectID, issues[i].ID, []deliverystore.ConversationMR{conversationContractMR(repoProject, 7, user)})
			results <- result{issues[i], user, keys, err}
		}()
	}
	close(start)
	won := 0
	for range issues {
		result := <-results
		if result.err != nil {
			t.Fatal(result.err)
		}
		stored, ok := peer.Issue(result.issue.ID)
		if !ok {
			t.Fatal("claim lost the issue")
		}
		if len(result.keys) == 0 {
			if stored.Status != "todo" || len(stored.DeliveryMRList()) != 0 {
				t.Fatalf("losing claim modified issue: %+v", stored)
			}
			continue
		}
		won++
		key := domain.MRDeliveryKey{Project: repoProject, IID: 7}
		states, err := peer.LookupMRDeliveryStates(ctx, []domain.MRDeliveryKey{key})
		if err != nil || !slices.Equal(result.keys, []domain.MRDeliveryKey{key}) ||
			states[key].IssueID != stored.ID || states[key].RegisteredBy != result.user ||
			stored.Status != "in_review" || len(stored.DeliveryMRList()) != 1 {
			t.Fatalf("winning claim diverged from tracker: %+v, %+v, %v", stored, states, err)
		}
	}
	if won != 1 {
		t.Fatalf("expected one winner, got %d", won)
	}
}

func testConversationMRRegistrationRollback(t *testing.T, writer, peer *Store) {
	t.Helper()
	issue := domain.Issue{ID: "mr-rollback-issue", ProjectID: "mr-test-project", Status: "closed"}
	if err := writer.PutIssue(issue); err != nil {
		t.Fatal(err)
	}
	mr := conversationContractMR("explicit/rollback", 8, 43)
	ctx := t.Context()
	key := domain.MRDeliveryKey{Project: mr.Project, IID: mr.IID}
	forced := errors.New("injected issue update failure")
	const callback = "test:reject_conversation_delivery_issue_write"
	if err := writer.DB.Callback().Update().Before("gorm:update").Register(callback, func(db *gorm.DB) {
		if db.Statement.Table == "issues" {
			db.AddError(forced)
		}
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.DB.Callback().Update().Remove(callback) })
	if got, err := writer.RegisterConversationMRs(ctx, issue.ProjectID, issue.ID, []deliverystore.ConversationMR{mr}); !errors.Is(err, forced) || len(got) != 0 {
		t.Fatalf("issue write failure returned %v, %v", got, err)
	}
	if states, err := peer.LookupMRDeliveryStates(ctx, []domain.MRDeliveryKey{key}); err != nil || len(states) != 0 {
		t.Fatalf("failed issue write left a tracker row: %+v, %v", states, err)
	}
	before, ok := peer.Issue(issue.ID)
	if !ok || len(before.DeliveryMRList()) != 0 || before.Status != "closed" {
		t.Fatalf("failed registration changed issue: %+v", before)
	}
	if got, err := peer.RegisterConversationMRs(ctx, issue.ProjectID, issue.ID, []deliverystore.ConversationMR{mr}); err != nil || !slices.Equal(got, []domain.MRDeliveryKey{key}) {
		t.Fatalf("retry after rollback returned %v, %v", got, err)
	}
	after, ok := peer.Issue(issue.ID)
	if !ok || len(after.DeliveryMRList()) != 1 || after.Status != before.Status ||
		after.CloseSource != before.CloseSource || !after.CompletedAt.Equal(before.CompletedAt) {
		t.Fatalf("successful registration changed the existing closure: %+v", after)
	}
}

func conversationContractMR(project string, iid int, userID int64) deliverystore.ConversationMR {
	return deliverystore.ConversationMR{
		DeliveryMR: domain.DeliveryMR{
			Project: project, IID: iid, URL: domain.GongfengMRURL(project, iid), State: "opened",
			RepositoryID: "mr-test-repo", Repository: "Existing repository", TargetBranch: "master",
		},
		RegisteredBy: userID,
	}
}
