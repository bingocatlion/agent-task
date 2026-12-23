// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"slices"
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

func TestScyllaExecutionBusinessDomainCatalogResumesBothLineages(t *testing.T) {
	for _, lineage := range []struct {
		name  string
		issue bool
	}{{"ordinary", false}, {"issue-import", true}} {
		t.Run(lineage.name, func(t *testing.T) {
			ctx, session, keyspace := testScyllaCatalog(t)
			if _, err := ApplyBusinessDomainCatalog(ctx, session, keyspace); err == nil {
				t.Fatal("business domain upgrade accepted an empty catalog")
			}
			base, err := ApplyCatalog(ctx, session, keyspace, true)
			assertScyllaCatalogInstalled(t, base, catalogMySQLIssueDispatchVersion-1, err)
			if lineage.issue {
				base, err = ApplyCatalogWithMySQLIssueDispatch(ctx, session, keyspace)
				assertScyllaCatalogInstalled(t, base, catalogMySQLIssueDispatchVersion, err)
			}
			if _, err := OpenBusinessDomainsRepo(ctx, session, keyspace); err == nil {
				t.Fatal("repository opened before the business domain release was installed")
			}
			db, plan, _, err := catalogConfiguration(ctx, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			plan, err = extendBusinessDomainCatalogPlan(plan)
			if err != nil {
				t.Fatal(err)
			}
			step := plan[len(plan)-1]
			prepared, err := db.prepare(ctx, step)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := OpenBusinessDomainsRepo(ctx, session, keyspace); err == nil {
				t.Fatal("repository opened after preparation without an applied receipt")
			}
			upgraded, err := ApplyBusinessDomainCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, upgraded, base.Version+1, err)
			last := upgraded.History[base.Version]
			if !slices.Equal(upgraded.History[:base.Version], base.History) || last.BatchID != prepared.batch ||
				last.Filename != step.Filename || last.SHA256 != step.SHA256 || hasMySQLIssueDispatchCatalog(upgraded) != lineage.issue {
				t.Fatalf("business domain upgrade changed its lineage or prepared evidence: %+v", last)
			}
			if !lineage.issue {
				if _, err := ApplyCatalogWithMySQLIssueDispatch(ctx, session, keyspace); err == nil {
					t.Fatal("ordinary business domain v26 was mistaken for Issue import v26")
				}
			}
			if _, err := OpenBusinessDomainsRepo(ctx, session, keyspace); err != nil {
				t.Fatal(err)
			}
			if err := db.executeSchema(ctx, "ALTER TABLE @keyspace@."+businessDomainTable+" ADD unexpected_column int"); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenBusinessDomainsRepo(ctx, session, keyspace); err == nil {
				t.Fatal("repository accepted physical schema drift")
			}
		})
	}
}

func TestScyllaExecutionBusinessDomainsFenceVersionsAndNameClaims(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyBusinessDomainCatalog(ctx, session, keyspace); err != nil {
		t.Fatal(err)
	}
	repo, err := OpenBusinessDomainsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for _, id := range []string{"alpha", "beta"} {
		go func() {
			results <- repo.PutBusinessDomain(domain.BusinessDomain{
				ID: id, Name: " Original ", Active: true, ManagerIDs: []int64{1}, ViewerIDs: []int64{2},
			}, nil)
		}()
	}
	assertOneBusinessDomainWrite(t, results)
	items, err := repo.BusinessDomains()
	if err != nil || len(items) != 1 || items[0].Name != "Original" || !items[0].Active {
		t.Fatalf("unexpected directory entries: %+v %v", items, err)
	}
	old := items[0]
	for _, name := range []string{"Renamed one", "Renamed two"} {
		go func() {
			changed := old
			changed.Name, changed.Active, changed.ViewerIDs = name, false, []int64{3}
			results <- repo.PutBusinessDomain(changed, &old.UpdatedAt)
		}()
	}
	assertOneBusinessDomainWrite(t, results)
	saved, err := repo.BusinessDomain(old.ID)
	if err != nil || saved.Active || !saved.CreatedAt.Equal(old.CreatedAt) || !saved.UpdatedAt.After(old.UpdatedAt) ||
		!slices.Equal(saved.ManagerIDs, old.ManagerIDs) || !slices.Equal(saved.ViewerIDs, []int64{3}) {
		t.Fatalf("versioned rename did not persist the exact roles and state: %+v %v", saved, err)
	}
	if err := repo.PutBusinessDomain(old, &old.UpdatedAt); !errors.Is(err, errBusinessDomainChanged) {
		t.Fatalf("stale version could restore revoked authority: %v", err)
	}
	if err := repo.PutBusinessDomain(domain.BusinessDomain{ID: "new", Name: "Original"}, nil); err != nil {
		t.Fatalf("atomic rename did not free the prior name: %v", err)
	}
	contendedName := domain.BusinessDomain{ID: "new", Name: saved.Name}
	newEntry, err := repo.BusinessDomain("new")
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.PutBusinessDomain(contendedName, &newEntry.UpdatedAt); !errors.Is(err, errBusinessDomainChanged) {
		t.Fatalf("rename stole an existing name: %v", err)
	}
	if err := repo.PutBusinessDomain(domain.BusinessDomain{ID: "claim", Name: "Original"}, nil); !errors.Is(err, errBusinessDomainChanged) {
		t.Fatalf("failed rename released the current name: %v", err)
	}
	invalid := domain.BusinessDomain{ID: "overlap", Name: "Invalid roles", ManagerIDs: []int64{5}, ViewerIDs: []int64{5}}
	if err := repo.PutBusinessDomain(invalid, nil); err == nil {
		t.Fatal("same account was accepted as both manager and viewer")
	} else if result, ok := apperr.As(err); !ok || result.Kind != apperr.Invalid {
		t.Fatalf("unexpected role validation error: %v", err)
	}
}

func assertOneBusinessDomainWrite(t *testing.T, results <-chan error) {
	t.Helper()
	var accepted, conflicts int
	for range 2 {
		switch err := <-results; {
		case err == nil:
			accepted++
		case errors.Is(err, errBusinessDomainChanged):
			conflicts++
		default:
			t.Fatalf("unexpected concurrent write outcome: %v", err)
		}
	}
	if accepted != 1 || conflicts != 1 {
		t.Fatalf("got %d accepted and %d conflicting writes, want one of each", accepted, conflicts)
	}
}
