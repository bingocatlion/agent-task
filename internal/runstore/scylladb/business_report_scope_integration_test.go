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
)

func TestScyllaExecutionBusinessReportScopeRevalidatesBetweenAPIInstances(t *testing.T) {
	// The common hosted shard uses RF1. Run the same independent-session
	// assertions at RF3 with a three-member loopback fixture when selected.
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
		replication = 3
	}
	setup, writerSession, keyspace := testScyllaCatalogWithReplication(t, replication)
	base, err := ApplyCatalog(setup, writerSession, keyspace, true)
	assertScyllaCatalogInstalled(t, base, catalogMySQLIssueDispatchVersion-1, err)
	directory, err := ApplyBusinessDomainCatalog(setup, writerSession, keyspace)
	assertScyllaCatalogInstalled(t, directory, base.Version+1, err)
	current, err := ApplyBusinessDomainAssignmentCatalog(setup, writerSession, keyspace)
	assertScyllaCatalogInstalled(t, current, directory.Version+1, err)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	readerSession, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	defer readerSession.Close()
	reader, err := OpenBusinessReportScopesRepo(ctx, readerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := OpenBusinessDomainAssignmentsRepo(ctx, writerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	accounts, err := OpenAccountsRepo(ctx, writerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := OpenProjectsRepo(ctx, writerSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	makeActor := func(login string) projectstore.BusinessReportActor {
		t.Helper()
		user, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil {
			t.Fatal(err)
		}
		return projectstore.BusinessReportActor{UserID: user.ID, LoginName: user.LoginName}
	}
	owner, viewer, admin := makeActor("Scope-Owner"), makeActor("Scope-Viewer"), makeActor("Scope-Admin")
	if err := accounts.SetUserPlatformRole(admin.UserID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"assigned", "available-empty"} {
		if err := writer.domains.PutBusinessDomain(domain.BusinessDomain{ID: id, Name: id, Active: true, ViewerIDs: []int64{viewer.UserID}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, project := range []domain.Project{
		{ID: "domain-project", Name: "Domain", OwnerID: owner.UserID},
		{ID: "shared-unclassified", Name: "Shared", OwnerID: owner.UserID, Members: []domain.ProjectMember{{UserID: viewer.UserID, Role: domain.ProjectRoleMember}}},
		{ID: "viewer-project", Name: "Own", OwnerID: viewer.UserID},
		{ID: "archived", Name: "Archived", OwnerID: viewer.UserID},
	} {
		if err := projects.PutProject(project); err != nil {
			t.Fatal(err)
		}
	}
	archived := time.Now().UTC()
	if err := projects.SetProjectArchived("archived", &archived, viewer.UserID); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.SetProjectBusinessDomain(ctx, BusinessDomainAssignmentRequest{ProjectID: "domain-project", TargetID: "assigned",
		ActorID: owner.UserID, OwnerOnly: true, OperationID: "b0510000-0000-4000-8000-000000000001"}); err != nil {
		t.Fatal(err)
	}
	const protected = "evidence visible only after validation"
	check := func(wanted ...string) func(context.Context, BusinessReportScope) (domain.BusinessDomainReport, error) {
		return func(_ context.Context, scope BusinessReportScope) (domain.BusinessDomainReport, error) {
			t.Helper()
			ids := make([]string, 0, len(scope.Projects))
			for _, project := range scope.Projects {
				ids = append(ids, project.ID)
			}
			if !slices.Equal(ids, wanted) {
				t.Fatalf("unexpected evidence scope %v; want %v", ids, wanted)
			}
			return domain.BusinessDomainReport{Attribution: protected}, nil
		}
	}
	for _, described := range []struct {
		selector string
		actor    projectstore.BusinessReportActor
		ids      []string
	}{
		{"assigned", viewer, []string{"domain-project"}},
		{"", viewer, []string{"domain-project", "viewer-project"}},
		{"unclassified", viewer, []string{"viewer-project"}},
		{"assigned", admin, []string{"domain-project"}},
	} {
		if report, err := reader.WithBusinessReportScope(ctx, described.selector, described.actor, check(described.ids...)); err != nil || report.Attribution != protected {
			t.Fatalf("selector %q rejected an authorized report: %+v %v", described.selector, report, err)
		}
	}
	for _, selection := range []string{"all", "unclassified"} {
		if _, err := reader.WithBusinessReportScope(ctx, selection, admin, check()); !errors.Is(err, errBusinessReportProjectCatalog) {
			t.Fatalf("admin selector %q hid an incomplete index: %v", selection, err)
		}
	}
	if report, err := reader.WithBusinessReportScope(ctx, "available-empty", viewer, nil); err != nil || report.Attribution != "" || len(report.Projects) != 0 {
		t.Fatalf("an authorized empty domain was not proved: %+v %v", report, err)
	}
	if _, err := reader.WithBusinessReportScope(ctx, "assigned", owner, check()); !errors.Is(err, errBusinessReportDenied) {
		t.Fatalf("project ownership bypassed current domain role: %v", err)
	}
	witnessMismatch := viewer
	witnessMismatch.LoginName = owner.LoginName
	if _, err := reader.WithBusinessReportScope(ctx, "assigned", witnessMismatch, check()); !errors.Is(err, errBusinessReportDenied) {
		t.Fatalf("a mismatched session login passed the account check: %v", err)
	}
	assertInvalidated := func(selection string, actor projectstore.BusinessReportActor, mutate func()) {
		t.Helper()
		report, err := reader.WithBusinessReportScope(ctx, selection, actor, func(context.Context, BusinessReportScope) (domain.BusinessDomainReport, error) {
			mutate()
			return domain.BusinessDomainReport{Attribution: protected}, nil
		})
		if !errors.Is(err, errBusinessReportScopeChanged) || report.Attribution != "" {
			t.Fatalf("changed scope leaked or misclassified report for %q: %+v %v", selection, report, err)
		}
	}
	assertInvalidated("all", viewer, func() {
		if err := projects.PutProject(domain.Project{ID: "new-visible-project", OwnerID: viewer.UserID}); err != nil {
			t.Fatal(err)
		}
	})
	assertInvalidated("unclassified", viewer, func() {
		updated, found := projects.Project("viewer-project")
		if !found {
			t.Fatal("project candidate disappeared")
		}
		updated.OwnerID = owner.UserID
		if err := projects.PutProject(updated); err != nil {
			t.Fatal(err)
		}
	})
	assertInvalidated("assigned", admin, func() {
		if err := accounts.SetUserPlatformRole(admin.UserID, ""); err != nil {
			t.Fatal(err)
		}
	})
	assertInvalidated("assigned", viewer, func() {
		first, err := writer.domains.BusinessDomain("assigned")
		if err != nil {
			t.Fatal(err)
		}
		revoked := first
		revoked.ViewerIDs = nil
		if err := writer.domains.PutBusinessDomain(revoked, &first.UpdatedAt); err != nil {
			t.Fatal(err)
		}
		changed, err := writer.domains.BusinessDomain("assigned")
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.domains.PutBusinessDomain(first, &changed.UpdatedAt); err != nil {
			t.Fatal(err)
		}
	})
	if err := writerSession.QueryWithContext(ctx, "DROP TABLE "+writer.candidates).Exec(); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.WithBusinessReportScope(ctx, "assigned", viewer, check()); !errors.Is(err, errBusinessReportScopeUnavailable) {
		t.Fatalf("missing candidate table was reported as an empty scope: %v", err)
	}
}
