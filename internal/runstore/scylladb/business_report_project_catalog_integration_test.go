// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"
	"agentflow/internal/repositorystore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBusinessReportProjectCatalogBackfillsAndFencesCompleteness(t *testing.T) {
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
		replication = 3
	}
	setup, writerSession, keyspace := testScyllaCatalogWithReplication(t, replication)
	base := installBusinessReportProjectCatalogPredecessor(t, setup, writerSession, keyspace, false)
	accounts, err := OpenAccountsRepo(setup, writerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	created, err := accounts.RefreshIdentity(domain.User{LoginName: "platform-reporter"})
	if err != nil {
		t.Fatal(err)
	}
	if err := accounts.SetUserPlatformRole(created.ID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	admin := projectstore.BusinessReportActor{UserID: created.ID, LoginName: created.LoginName}
	legacyWriter, err := OpenProjectsRepo(setup, writerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"assigned", "archived", "legacy", "ownerless"} {
		if err := legacyWriter.PutProject(domain.Project{ID: id, Name: id, OwnerID: created.ID}); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate an old migrated row with no owner and no assigned domain. Its
	// existence must be discovered from project authority, not an owner index.
	if err := writerSession.QueryWithContext(setup, "UPDATE "+legacyWriter.projects+" SET owner_user_id=0 WHERE project_id='ownerless'").Exec(); err != nil {
		t.Fatal(err)
	}
	archived := time.Now().UTC()
	if err := legacyWriter.SetProjectArchived("archived", &archived, created.ID); err != nil {
		t.Fatal(err)
	}
	assignments, err := OpenBusinessDomainAssignmentsRepo(setup, writerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if err := assignments.domains.PutBusinessDomain(domain.BusinessDomain{ID: "existing-business-domain", Name: "Existing business domain", Active: true}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := assignments.SetProjectBusinessDomain(setup, BusinessDomainAssignmentRequest{ProjectID: "assigned", TargetID: "existing-business-domain",
		ActorID: created.ID, OwnerOnly: true, OperationID: "ca7a1000-0000-4000-8000-000000000001"}); err != nil {
		t.Fatal(err)
	}
	legacyScope, err := OpenBusinessReportScopesRepo(setup, writerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacyScope.WithBusinessReportScope(setup, "all", admin, nil); !errors.Is(err, errBusinessReportProjectCatalog) {
		t.Fatalf("global report used a catalog before verification: %v", err)
	}
	// Restart with a prepared ledger and only one project catalogued. The
	// audited upgrade must finish the existing-project scan before sealing.
	db, plan, _, err := catalogConfiguration(setup, writerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	plan, err = extendBusinessReportProjectCatalogPlan(plan)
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
	partial := newBusinessReportProjectIndex(writerSession, keyspace)
	if err := partial.initializeBucket(setup, businessReportProjectBucket("legacy")); err != nil {
		t.Fatal(err)
	}
	if err := partial.prepareCandidate(setup, "legacy"); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenBusinessReportScopesRepo(setup, writerSession, keyspace); err == nil {
		t.Fatal("prepared but incomplete catalog opened a report reader")
	}
	installed, err := ApplyBusinessReportProjectCatalog(setup, writerSession, keyspace)
	assertScyllaCatalogInstalled(t, installed, base.Version+1, err)
	if !slices.Equal(installed.History[:base.Version], base.History) || installed.History[base.Version].BatchID != prepared.batch {
		t.Fatal("project catalog changed its predecessor or restart receipt")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	scope, err := OpenBusinessReportScopesRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := OpenProjectsRepo(ctx, writerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"assigned", "archived", "legacy", "ownerless"} {
		if found, err := scope.catalog.contains(ctx, businessReportProjectBucket(id), id); err != nil || !found {
			t.Fatalf("migration missed existing authority %q: %t %v", id, found, err)
		}
	}
	if err := writer.PutProjectForRepositoryActor(domain.Project{ID: "new-project", Name: "new-project", OwnerID: created.ID},
		repositorystore.Actor{UserID: created.ID}); err != nil {
		t.Fatal(err)
	}
	if err := scope.catalog.prepareCandidate(ctx, "never-published"); err != nil {
		t.Fatal(err)
	}
	assertScope := func(selector string, expected ...string) {
		t.Helper()
		const marker = "authorized evidence"
		report, err := scope.WithBusinessReportScope(ctx, selector, admin, func(_ context.Context, input BusinessReportScope) (domain.BusinessDomainReport, error) {
			ids := make([]string, 0, len(input.Projects))
			for _, value := range input.Projects {
				ids = append(ids, value.ID)
			}
			if !slices.Equal(ids, expected) {
				t.Fatalf("global %s: got %v, want %v", selector, ids, expected)
			}
			return domain.BusinessDomainReport{Attribution: marker}, nil
		})
		if err != nil || report.Attribution != marker {
			t.Fatalf("global %s evidence failed: %+v %v", selector, report, err)
		}
	}
	assertScope("all", "assigned", "legacy", "new-project", "ownerless")
	assertScope("unclassified", "legacy", "new-project", "ownerless")
	report, err := scope.WithBusinessReportScope(ctx, "all", admin, func(_ context.Context, input BusinessReportScope) (domain.BusinessDomainReport, error) {
		if err := writer.PutProject(domain.Project{ID: "late-created", Name: "late-created", OwnerID: created.ID}); err != nil {
			return domain.BusinessDomainReport{}, err
		}
		return domain.BusinessDomainReport{Attribution: "must not be returned"}, nil
	})
	if !errors.Is(err, errBusinessReportScopeChanged) || report.Attribution != "" {
		t.Fatalf("late project was missed by global revalidation: %+v %v", report, err)
	}
	assertScope("all", "assigned", "late-created", "legacy", "new-project", "ownerless")

	bucket := businessReportProjectBucket("ownerless")
	deleteCandidate := "DELETE FROM " + scope.catalog.table + " WHERE bucket=? AND entry_kind=? AND project_id=?"
	if err := writerSession.QueryWithContext(ctx, deleteCandidate, bucket, businessReportProjectCandidate, "ownerless").Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	if _, err := scope.WithBusinessReportScope(ctx, "unclassified", admin, nil); !errors.Is(err, errBusinessReportProjectCatalog) {
		t.Fatalf("lost ownerless candidate was mistaken for a complete catalog: %v", err)
	}
	clearCount := "UPDATE " + scope.catalog.table + " SET entry_count=null WHERE bucket=? AND entry_kind=? AND project_id=?"
	if err := writerSession.QueryWithContext(ctx, clearCount, bucket, businessReportProjectLedger, businessReportProjectCountKey).Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	for nonce := 0; nonce < 4096; nonce++ {
		id := fmt.Sprintf("unpublished-%d", nonce)
		if businessReportProjectBucket(id) != bucket {
			continue
		}
		if err := writer.PutProject(domain.Project{ID: id, OwnerID: created.ID}); !errors.Is(err, errBusinessReportProjectCatalog) {
			t.Fatalf("project publisher bypassed missing catalog coverage: %v", err)
		}
		if _, found, err := writer.ReadProject(ctx, id); err != nil || found {
			t.Fatalf("failed catalog preparation published project authority: %t %v", found, err)
		}
		return
	}
	t.Fatal("could not select a project in the damaged bucket")
}

func TestScyllaExecutionBusinessReportProjectCatalogProvesEmptyIssueImportLineage(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	base := installBusinessReportProjectCatalogPredecessor(t, ctx, session, keyspace, true)
	installed, err := ApplyBusinessReportProjectCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, installed, base.Version+1, err)
	if !slices.Equal(installed.History[:base.Version], base.History) || !hasMySQLIssueDispatchCatalog(installed) {
		t.Fatal("project catalog rewrote the Issue-import lineage")
	}
	repo, err := OpenBusinessReportScopesRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	created, err := repo.accounts.RefreshIdentity(domain.User{LoginName: "empty-platform-reporter"})
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.accounts.SetUserPlatformRole(created.ID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	actor := projectstore.BusinessReportActor{UserID: created.ID, LoginName: created.LoginName}
	if result, err := repo.WithBusinessReportScope(ctx, "all", actor, nil); err != nil || result.Attribution != "" || len(result.Projects) != 0 {
		t.Fatalf("complete empty project authority did not yield a zero report: %+v %v", result, err)
	}
}

func installBusinessReportProjectCatalogPredecessor(t *testing.T, ctx context.Context, session *gocql.Session, keyspace string, issue bool) executionstorage.Audit {
	t.Helper()
	base, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, base, catalogMySQLIssueDispatchVersion-1, err)
	if issue {
		base, err = ApplyCatalogWithMySQLIssueDispatch(ctx, session, keyspace)
		assertScyllaCatalogInstalled(t, base, catalogMySQLIssueDispatchVersion, err)
	}
	directory, err := ApplyBusinessDomainCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, directory, base.Version+1, err)
	assignments, err := ApplyBusinessDomainAssignmentCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, assignments, directory.Version+1, err)
	return assignments
}
