// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
)

func mongoDeliveryFixture(t *testing.T) (context.Context, *ExecutionStores, *ExecutionStores) {
	t.Helper()
	ctx, runs := testRepo(t, nil)
	open := func() *ExecutionStores {
		stores, _, err := OpenExecutionStores(ctx, runs.db, nil)
		if err != nil || stores.Deliveries == nil {
			t.Fatalf("open delivery store: %v", err)
		}
		return stores
	}
	stores := open()
	for _, id := range []string{"one", "two"} {
		if err := stores.Projects.PutProject(domain.Project{ID: id, OwnerID: 19, WorkflowID: "project-workflow"}); err != nil {
			t.Fatal(err)
		}
		if err := stores.Issues.PutIssue(domain.Issue{ID: "issue-" + id, ProjectID: id, Status: "todo", Title: "Work"}); err != nil {
			t.Fatal(err)
		}
	}
	return ctx, stores, open()
}

func mongoConversationMR(iid int, user int64) deliverystore.ConversationMR {
	return deliverystore.ConversationMR{DeliveryMR: domain.DeliveryMR{Project: "team/repo", IID: iid, URL: domain.GongfengMRURL("team/repo", iid), RepositoryID: "repo", State: "merged"}, RegisteredBy: user}
}

func TestMongoConversationMRHostEvidence(t *testing.T) {
	ctx, stores, peer := mongoDeliveryFixture(t)
	repo := stores.Deliveries
	first, second := mongoConversationMR(9, 25), mongoConversationMR(2, 26)
	keys := []domain.MRDeliveryKey{{Project: first.Project, IID: first.IID}, {Project: second.Project, IID: second.IID}}
	merged := time.Date(2026, 6, 1, 7, 30, 0, 987654321, time.UTC)
	checked := merged.Add(time.Hour)
	created := merged.Add(-time.Hour)
	legacy := mrDeliveryDoc{CreatedAtNS: timeToUnixNS(&created), ID: keys[1], RegisteredBy: 17, URL: "legacy", State: "merged", TargetBranch: "main", MergedAtNS: timeToUnixNS(&merged), CheckedAtNS: timeToUnixNS(&checked)}
	if _, err := repo.db.Collection(mrDeliveryStates).InsertOne(ctx, legacy); err != nil {
		t.Fatal(err)
	}
	batch := []deliverystore.ConversationMR{first, second, first}
	if got, err := repo.RegisterConversationMRs(ctx, "two", "issue-one", batch); !errors.Is(err, issuestore.ErrIssueScopeChanged) || len(got) != 0 {
		t.Fatalf("scope change: %v %v", got, err)
	}
	if got, err := repo.RegisterConversationMRs(ctx, "one", "missing", batch); !errors.Is(err, issuestore.ErrIssueNotFound) || len(got) != 0 {
		t.Fatalf("missing issue: %v %v", got, err)
	}
	if got, err := repo.RegisterConversationMRs(ctx, "one", "issue-one", batch); err != nil || !slices.Equal(got, keys) {
		t.Fatalf("registration: %v %v", got, err)
	}
	issue, found := peer.Issues.Issue("issue-one")
	if !found || issue.Status != "in_review" || len(issue.DeliveryMRList()) != 2 || issue.DeliveryMRList()[0].URL != first.URL || issue.RepositoryID != "repo" {
		t.Fatalf("issue: %+v", issue)
	}
	if got, err := peer.Deliveries.RegisterConversationMRs(ctx, "one", issue.ID, []deliverystore.ConversationMR{mongoConversationMR(9, 87)}); err != nil || len(got) != 0 {
		t.Fatalf("replay: %v %v", got, err)
	}
	lookup := func() domain.MRDeliveryState {
		t.Helper()
		rows, err := peer.Deliveries.LookupMRDeliveryStates(ctx, keys)
		if err != nil || len(rows) != 2 {
			t.Fatalf("lookup: %+v %v", rows, err)
		}
		old := rows[keys[1]]
		if old.CreatedAt != created || old.RegisteredBy != 17 || old.MRURL != second.URL || old.IssueID != issue.ID || old.MergedAt != merged || old.CheckedAt != checked || old.State != "merged" {
			t.Fatalf("lost poll state: %+v", old)
		}
		return rows[keys[0]]
	}
	if row := lookup(); !row.CreatedAt.IsZero() || row.RegisteredBy != 25 || row.State != "unknown" || !row.MergedAt.IsZero() {
		t.Fatalf("inferred host evidence: %+v", row)
	}
	checkedAt := checked
	observe := func(state string, at, want time.Time) {
		t.Helper()
		checkedAt = checkedAt.Add(time.Minute)
		if err := repo.RecordMRState(ctx, keys[0], state, "refs/heads/main", at, checkedAt); err != nil {
			t.Fatal(err)
		}
		if row := lookup(); row.MergedAt != want || row.State != state || row.TargetBranch != "main" || row.CheckedAt != checkedAt {
			t.Fatalf("host observation: %+v", row)
		}
	}
	later := merged.Add(time.Second)
	observe("merged", later, later)
	observe("merged", time.Time{}, later)
	evidence := func(scope []string, want int) {
		t.Helper()
		rows, err := peer.Deliveries.BusinessMREvidence(ctx, scope)
		if err != nil || len(rows) != want {
			t.Fatalf("scope %v: %+v %v", scope, rows, err)
		}
		if want == 2 && (rows[0].MergedAt != merged || rows[1].MergedAt != later) {
			t.Fatalf("lost individual merge times: %+v", rows)
		}
	}
	evidence(nil, 0)
	evidence([]string{"two"}, 0)
	evidence([]string{"one", "one"}, 2)
	issue.ProjectID = "two"
	issue.Number = 2
	if err := stores.Issues.PutIssue(issue); err != nil {
		t.Fatal(err)
	}
	evidence([]string{"one"}, 0)
	// Only the legacy row without an original registration project follows
	// the Issue. Selecting both projects must not reintroduce the bound row.
	for _, scope := range [][]string{{"two"}, {"one", "two"}} {
		rows, err := peer.Deliveries.BusinessMREvidence(ctx, scope)
		if err != nil || len(rows) != 1 || rows[0].MRIID != second.IID {
			t.Fatalf("moved issue evidence %v: %+v %v", scope, rows, err)
		}
	}
	observe("closed", later, time.Time{})
	observe("reopened", time.Time{}, time.Time{})
	if err := repo.RecordMRState(ctx, keys[0], "merged", "obsolete", later, checkedAt.Add(-time.Nanosecond)); err != nil {
		t.Fatal(err)
	}
	if row := lookup(); row.State != "reopened" || !row.MergedAt.IsZero() || row.CheckedAt != checkedAt || row.TargetBranch != "main" {
		t.Fatalf("stale observation overwrote reopen: %+v", row)
	}
	observe("merged", time.Time{}, time.Time{})
}

func TestMongoConversationMRConcurrentClaimsAndRollback(t *testing.T) {
	ctx, stores, peer := mongoDeliveryFixture(t)
	mr := mongoConversationMR(7, 45)
	key := domain.MRDeliveryKey{Project: mr.Project, IID: mr.IID}
	if got, err := stores.Deliveries.RegisterConversationMRs(ctx, "one", "issue-one", []deliverystore.ConversationMR{mr, {}}); err == nil || len(got) != 0 {
		t.Fatalf("failed batch: %v %v", got, err)
	}
	if got, err := peer.Deliveries.LookupMRDeliveryStates(ctx, []domain.MRDeliveryKey{key}); err != nil || len(got) != 0 {
		t.Fatalf("partial claim: %+v %v", got, err)
	}
	if issue, ok := peer.Issues.Issue("issue-one"); !ok || len(issue.DeliveryMRList()) != 0 || issue.Status != "todo" {
		t.Fatalf("partial issue: %+v", issue)
	}
	type claim struct {
		project string
		user    int64
		keys    []domain.MRDeliveryKey
		err     error
	}
	results := make(chan claim, 2)
	start := make(chan struct{})
	for i, project := range []string{"one", "two"} {
		repo := []*DeliveryRepo{stores.Deliveries, peer.Deliveries}[i]
		go func() {
			<-start
			user := int64(45 + i)
			keys, err := repo.RegisterConversationMRs(ctx, project, "issue-"+project, []deliverystore.ConversationMR{mongoConversationMR(7, user)})
			results <- claim{project, user, keys, err}
		}()
	}
	close(start)
	var winner claim
	for range 2 {
		got := <-results
		if got.err != nil {
			t.Fatal(got.err)
		}
		issue, ok := stores.Issues.Issue("issue-" + got.project)
		if !ok || len(issue.DeliveryMRList()) != len(got.keys) {
			t.Fatalf("inconsistent claim %+v issue %+v", got, issue)
		}
		if len(got.keys) > 0 {
			if winner.project != "" || !slices.Equal(got.keys, []domain.MRDeliveryKey{key}) {
				t.Fatalf("duplicate winner %+v", got)
			}
			winner = got
		}
	}
	rows, err := peer.Deliveries.LookupMRDeliveryStates(ctx, []domain.MRDeliveryKey{key})
	if err != nil || winner.project == "" || rows[key].IssueID != "issue-"+winner.project || rows[key].RegisteredBy != winner.user {
		t.Fatalf("claim %+v rows %+v err %v", winner, rows, err)
	}
}

func TestMongoConversationMRV23UpgradeAndReverseCoverage(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = mysqlMongoRunHistoryCatalogVersion
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	_, audit, err := OpenExecutionStores(ctx, db, nil)
	if err == nil || audit.Version != prior || !mySQLMongoLegacyCatalog(ctx, db, audit) {
		t.Fatalf("legacy prefix %+v %v", audit, err)
	}
	if err := db.CreateCollection(ctx, mysqlMongoRuntimeFence); err != nil {
		t.Fatal(err)
	}
	if _, err := inventoryMySQLMongoReverseCollections(ctx, db, prior); err != nil {
		t.Fatal(err)
	}
	if err := db.Collection(mysqlMongoRuntimeFence).Drop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateCollection(ctx, mrDeliveryStates); err != nil {
		t.Fatal(err)
	}
	if mySQLMongoLegacyCatalog(ctx, db, audit) {
		t.Fatal("accepted an unrecorded MR collection")
	}
	after, err := ApplyExecutionCatalog(ctx, db, false)
	if err != nil || after.Version != schemaVersion || !slices.Equal(after.History[:prior], audit.History) {
		t.Fatalf("v23 upgrade: %+v %v", after, err)
	}
	codec := newMongoReverseCodec(db, executionstorage.MySQLMongoProjectSnapshot{}, 0)
	if err := codec.checkCoverage(ctx, schemaVersion); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Collection(mrDeliveryStates).InsertOne(ctx, mrDeliveryDoc{ID: domain.MRDeliveryKey{Project: "team/repo", IID: 1}, State: "opened"}); err != nil {
		t.Fatal(err)
	}
	if err := codec.checkCoverage(ctx, schemaVersion); err == nil || !strings.Contains(err.Error(), mrDeliveryStates) {
		t.Fatalf("reverse export must reject unrepresented MR data: %v", err)
	}
}
