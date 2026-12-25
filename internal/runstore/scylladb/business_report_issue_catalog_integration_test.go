// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBusinessReportIssueCatalogBackfillsAndVerifiesCurrentHeads(t *testing.T) {
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
		replication = 3
	}
	setup, writerSession, keyspace := testScyllaCatalogWithReplication(t, replication)
	base := installBusinessReportProjectCatalogPredecessor(t, setup, writerSession, keyspace, false)
	projectsAudit, err := ApplyBusinessReportProjectCatalog(setup, writerSession, keyspace)
	assertScyllaCatalogInstalled(t, projectsAudit, base.Version+1, err)

	legacy := openBusinessReportIssueFixture(t, setup, writerSession, keyspace)
	owner, err := legacy.accounts.RefreshIdentity(domain.User{LoginName: "issue-catalog-admin"})
	if err != nil {
		t.Fatal(err)
	}
	if err := legacy.accounts.SetUserPlatformRole(owner.ID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	actor := projectstore.BusinessReportActor{UserID: owner.ID, LoginName: owner.LoginName}
	createProject := func(repo *IssuesRepo, id string) {
		t.Helper()
		if err := repo.projects.PutProject(domain.Project{ID: id, Name: id, OwnerID: owner.ID}); err != nil {
			t.Fatal(err)
		}
	}
	const source, target, empty, issueID = "issue-catalog-old", "issue-catalog-destination", "issue-catalog-empty", "legacy-closed-issue"
	createProject(legacy, source)
	createProject(legacy, empty)
	original := domain.Issue{ID: issueID, ProjectID: source, Title: "Closed mapped requirement", Status: "closed"}
	if err := legacy.PutIssueForScope(setup, original, "", false); err != nil {
		t.Fatal(err)
	}
	// A child row and an unassigned Issue are excluded by the authority walk.
	comment := domain.IssueComment{ID: "old-comment", IssueID: issueID, Body: "Historical comment"}
	if err := legacy.PutCommentForScope(setup, comment, source); err != nil {
		t.Fatal(err)
	}
	if err := legacy.PutIssueForScope(setup, domain.Issue{ID: "unassigned", Title: "Unassigned", Status: "todo"}, "", false); err != nil {
		t.Fatal(err)
	}
	scopes, err := OpenBusinessReportScopesRepo(setup, writerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewBusinessReportIssueCatalogRepo(scopes, legacy); !errors.Is(err, errBusinessReportIssueCatalog) {
		t.Fatalf("existing database offered Issue coverage without its audit receipt: %v", err)
	}

	db, plan, _, err := catalogConfiguration(setup, writerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	plan, err = extendBusinessReportIssueCatalogPlan(plan)
	if err != nil {
		t.Fatal(err)
	}
	step := plan[len(plan)-1]
	prepared, err := db.prepare(setup, step)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ensureMigrationSchema(setup, plan, step); err != nil {
		t.Fatal(err)
	}
	// An interrupted migration initialized only one project and omitted the
	// Issue itself. Restart must finish backfill under the original receipt.
	if err := newBusinessReportIssueIndex(writerSession, keyspace).initializeProject(setup, source); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenProjectsRepo(setup, writerSession, keyspace); err == nil {
		t.Fatal("prepared Issue release allowed native writers to reopen")
	}
	installed, err := ApplyBusinessReportIssueCatalog(setup, writerSession, keyspace)
	assertScyllaCatalogInstalled(t, installed, projectsAudit.Version+1, err)
	if !slices.Equal(installed.History[:projectsAudit.Version], projectsAudit.History) || installed.History[projectsAudit.Version].BatchID != prepared.batch {
		t.Fatal("Issue catalog changed the predecessor history or its prepared receipt")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	writer := openBusinessReportIssueFixture(t, ctx, writerSession, keyspace)
	reader := openBusinessReportIssueFixture(t, ctx, peer, keyspace)
	scopes, err = OpenBusinessReportScopesRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := NewBusinessReportIssueCatalogRepo(scopes, reader)
	if err != nil {
		t.Fatal(err)
	}
	check := func(project string, expected ...string) []BusinessReportIssueRevision {
		t.Helper()
		result, err := catalog.ReadBusinessReportIssueCatalog(ctx, "all", actor, project)
		if err != nil || result.ProjectID != project || result.Issues == nil || len(result.Issues) != len(expected) {
			t.Fatalf("%q evidence: %+v %v", project, result, err)
		}
		for i, row := range result.Issues {
			if row.IssueID != expected[i] || row.Revision < 1 {
				t.Fatalf("%q evidence: %+v, expected %v", project, result, expected)
			}
		}
		return result.Issues
	}

	first := check(source, issueID)
	check(empty)
	createProject(writer, target)
	check(target)
	moved, found := writer.Issue(issueID)
	if !found {
		t.Fatal("legacy Issue absent after restart")
	}
	moved.ProjectID = target
	if err := writer.PutIssueForScope(ctx, moved, source, true); err != nil {
		t.Fatal(err)
	}
	check(source)
	if current := check(target, issueID); current[0].Revision <= first[0].Revision {
		t.Fatal("move did not replace the prior Issue revision")
	}

	failClosed := func(project string) {
		t.Helper()
		result, err := catalog.ReadBusinessReportIssueCatalog(ctx, "all", actor, project)
		if !errors.Is(err, errBusinessReportIssueCatalog) || result.ProjectID != "" || result.Issues != nil {
			t.Fatalf("incomplete evidence returned a result for %q: %+v %v", project, result, err)
		}
	}
	// Simulate a writer interrupted between candidate staging and Issue CAS.
	const fresh = "new-issue"
	if err := writer.reportCatalog.prepareCandidate(ctx, target, fresh); err != nil {
		t.Fatal(err)
	}
	failClosed(target)
	if err := writer.PutIssueForScope(ctx, domain.Issue{ID: fresh, ProjectID: target, Title: "New", Status: "todo"}, "", false); err != nil {
		t.Fatal(err)
	}
	check(target, issueID, fresh)

	// Exercise the exact intermediate and completed authoritative head states.
	mark := func(state string) {
		t.Helper()
		row, found, err := writer.issueRecord(ctx, fresh, 0)
		if err != nil || !found {
			t.Fatalf("Issue head absent: %t %v", found, err)
		}
		op, err := gocql.RandomUUID()
		if err != nil {
			t.Fatal(err)
		}
		query := "UPDATE " + writer.authority + " SET deletion_state=?, revision=?, operation_id=? WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=?"
		if applied, err := writer.cas(ctx, query, state, row.revision+1, op, fresh, row.revision); !applied || err != nil {
			t.Fatalf("write deletion fixture head: %t %v", applied, err)
		}
	}
	mark(issueDeletionAuditing)
	failClosed(target)
	mark(issueDeletionComplete)
	check(target, issueID)

	// A lost candidate with an intact ledger must not masquerade as zero.
	bucket := writer.reportCatalog.bucket(target, businessReportIssueBucket(issueID))
	if err := writerSession.QueryWithContext(ctx, "DELETE FROM "+bucket.table+" WHERE scope=? AND entry_kind=? AND issue_id=?",
		bucket.key, businessReportProjectCandidate, issueID).Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	failClosed(target)
	check(empty)
}

func TestScyllaExecutionBusinessReportIssueCatalogPreservesIssueImportLineage(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	base := installBusinessReportProjectCatalogPredecessor(t, ctx, session, keyspace, true)
	projects, err := ApplyBusinessReportProjectCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, projects, base.Version+1, err)
	issues, err := ApplyBusinessReportIssueCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, issues, projects.Version+1, err)
	replay, err := ApplyBusinessReportProjectCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, replay, issues.Version, err)
	if !slices.Equal(replay.History, issues.History) || !hasMySQLIssueDispatchCatalog(replay) {
		t.Fatal("Issue catalog changed the import lineage after restart")
	}
	fixture := openBusinessReportIssueFixture(t, ctx, session, keyspace)
	if fixture.reportCatalog == nil || fixture.dispatchImports == "" {
		t.Fatal("opening Issue coverage disabled historical dispatch import recognition")
	}
}

func openBusinessReportIssueFixture(t *testing.T, ctx context.Context, session *gocql.Session, keyspace string) *IssuesRepo {
	t.Helper()
	projects, err := OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	accounts, err := OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	issues, err := OpenIssuesRepo(ctx, session, keyspace, projects, accounts)
	if err != nil {
		t.Fatal(err)
	}
	return issues
}
