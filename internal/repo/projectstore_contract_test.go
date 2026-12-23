// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"

	"github.com/go-sql-driver/mysql"
)

func TestSQLiteProjectStoreContract(t *testing.T) {
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	store, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testProjectStoreContract(t, store.ProjectsRepo)
	t.Run("SOP detection", func(t *testing.T) { testSOPDetectionPersistence(t, store) })
}

func TestSQLiteBusinessReportProjectScope(t *testing.T) {
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	store, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	projects := store.ProjectsRepo
	if rows, err := projects.BusinessReportProjects(t.Context()); err != nil || len(rows) != 0 {
		t.Fatalf("initial scope: %#v, %v", rows, err)
	}
	archivedAt := time.Now().UTC()
	owner := int64(7)
	rows := []projectRow{
		{ID: "current", OwnerUserID: &owner, BusinessDomainID: "selected", Payload: mustJSON(domain.Project{ID: "current", Name: "Live", OwnerID: 99, BusinessDomainID: "stale"})},
		{ID: "archived", OwnerUserID: &owner, BusinessDomainID: "selected", Payload: mustJSON(domain.Project{ID: "archived", ArchivedAt: &archivedAt})},
	}
	if err := projects.DB.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	got, err := projects.BusinessReportProjects(t.Context())
	if err != nil || len(got) != 1 || got[0].ID != "current" || got[0].Name != "Live" || got[0].OwnerID != owner || got[0].BusinessDomainID != "selected" {
		t.Fatalf("authorized report attributes: %#v, %v", got, err)
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if rows, err := projects.BusinessReportProjects(cancelled); rows != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled scope read: %#v, %v", rows, err)
	}
	if err := projects.DB.Create(&projectRow{ID: "invalid", Payload: mustJSON(domain.Project{ID: "different"})}).Error; err != nil {
		t.Fatal(err)
	}
	if rows, err := projects.BusinessReportProjects(t.Context()); rows != nil || err == nil {
		t.Fatalf("corrupt scope was accepted: %#v, %v", rows, err)
	}
}

func TestPostgresProjectStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_PROJECTSTORE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_PROJECTSTORE_DSN to a fresh PostgreSQL execution fixture")
	}
	store, err := OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testProjectStoreContract(t, store.ProjectsRepo)
	t.Run("SOP detection", func(t *testing.T) { testSOPDetectionPersistence(t, store) })
}

func TestMySQLProjectStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_PROJECTSTORE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MYSQL_PROJECTSTORE_DSN to a fresh MySQL execution fixture")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid MySQL fixture configuration")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || config.Net != "tcp" || host != "127.0.0.1" || !strings.HasPrefix(config.DBName, "mantis_test_") {
		t.Fatal("MySQL project store fixture requires a fresh mantis_test_* database on 127.0.0.1")
	}
	store, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if existing := store.Projects(); len(existing) != 0 {
		t.Fatal("MySQL project store fixture already contains projects")
	}
	testProjectStoreContract(t, store.ProjectsRepo)
	t.Run("SOP detection", func(t *testing.T) { testSOPDetectionPersistence(t, store) })
}

func testProjectStoreContract(t *testing.T, store interface {
	projectstore.Store
	projectstore.EvolutionBudgetWriter
}) {
	t.Helper()
	t.Run("concurrent roster replacement", func(t *testing.T) {
		for i := range 12 {
			id := fmt.Sprintf("project-race-%d", i)
			err := store.PutProject(domain.Project{
				ID: id, Name: "Project", OwnerID: 10,
				Members: []domain.ProjectMember{{UserID: 20, Role: "maintainer"}},
			})
			if err != nil {
				t.Fatal(err)
			}
			base, ok := store.Project(id)
			if !ok || base.MembersVersion == "" {
				t.Fatalf("missing project snapshot for %s", id)
			}
			type result struct {
				want domain.Project
				err  error
			}
			start := make(chan struct{})
			results := make(chan result, 2)
			for _, user := range []int64{30, 40} {
				draft := base
				draft.OwnerID = user
				draft.Description = fmt.Sprintf("owner %d", user)
				draft.Members = []domain.ProjectMember{{UserID: user + 1, Role: "viewer"}}
				go func() {
					<-start
					results <- result{draft, store.PutProject(draft)}
				}()
			}
			close(start)
			var winner domain.Project
			commits, conflicts := 0, 0
			for range 2 {
				res := <-results
				switch app, ok := apperr.As(res.err); {
				case res.err == nil:
					winner = res.want
					commits++
				case ok && app.Kind == apperr.Conflict:
					conflicts++
				default:
					t.Fatalf("%s returned unexpected write error: %v", id, res.err)
				}
			}
			current, exists := store.Project(id)
			if commits != 1 || conflicts != 1 || !exists || current.OwnerID != winner.OwnerID ||
				current.MembersVersion == base.MembersVersion || current.Description != winner.Description ||
				len(current.Members) != 1 || domain.ProjectMemberRole(current, winner.OwnerID+1) != "viewer" {
				t.Fatalf("%s did not retain exactly the winning write: commits=%d conflicts=%d project=%+v", id, commits, conflicts, current)
			}
			scope, err := store.ProjectMemberships([]string{id, id, "missing-project"})
			p := scope[id]
			if err != nil || len(scope) != 1 || p.OwnerID != winner.OwnerID || len(p.Members) != 1 ||
				p.Members[0].UserID != winner.OwnerID+1 || p.Name != "" || p.Description != "" || p.MembersVersion != "" {
				t.Fatalf("%s did not return a narrow membership snapshot: %+v, %v", id, scope, err)
			}
			err = store.PutProject(domain.Project{ID: id, Name: "Edited", Description: "metadata only"})
			if err != nil {
				t.Fatal(err)
			}
			edited, ok := store.Project(id)
			if !ok || edited.Name != "Edited" || edited.MembersVersion != current.MembersVersion {
				t.Fatalf("%s metadata-only edit changed membership: %+v", id, edited)
			}
		}
	})
	t.Run("budget uses current project authority", func(t *testing.T) {
		const id = "project-budget"
		must := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		must(store.PutProject(domain.Project{ID: id, Name: "Budget", OwnerID: 10,
			Members: []domain.ProjectMember{{UserID: 20, Role: domain.ProjectRoleMaintainer}}}))
		update := projectstore.EvolutionBudgetUpdate{ProjectID: id, ActorID: 20,
			Budget: domain.EvoBudgetConfig{DailyTokenLimit: 100, UpdatedBy: 999}}
		must(store.UpdateEvolutionBudget(t.Context(), update))
		project, found := store.Project(id)
		if !found || project.EvolutionBudget == nil || project.EvolutionBudget.UpdatedBy != 20 {
			t.Fatalf("budget writer provenance missing: %+v", project.EvolutionBudget)
		}
		project.Members = []domain.ProjectMember{{UserID: 20, Role: domain.ProjectRoleViewer}}
		must(store.PutProject(project))
		update.Budget.DailyTokenLimit = 200
		if err, ok := apperr.As(store.UpdateEvolutionBudget(t.Context(), update)); !ok || err.Kind != apperr.Forbidden {
			t.Fatalf("viewer budget update: %v", err)
		}
		now := time.Now()
		must(store.SetProjectArchived(id, &now, 10))
		update.ActorID = 10
		if err, ok := apperr.As(store.UpdateEvolutionBudget(t.Context(), update)); !ok || err.Kind != apperr.NotFound {
			t.Fatalf("archived project budget update: %v", err)
		}
		after, found := store.Project(id)
		if !found || after.EvolutionBudget == nil || after.EvolutionBudget.DailyTokenLimit != 100 ||
			after.EvolutionBudget.UpdatedBy != 20 || domain.ProjectMemberRole(after, 20) != domain.ProjectRoleViewer {
			t.Fatalf("rejected update changed budget or roster: %+v", after)
		}
	})
	t.Run("join review and archive", func(t *testing.T) {
		const id = "project-join"
		if err := store.PutProject(domain.Project{ID: id, Name: "Project", OwnerID: 10}); err != nil {
			t.Fatal(err)
		}
		scope, err := store.ProjectMemberships([]string{id})
		if err != nil || scope[id].ID != id || scope[id].OwnerID != 10 || len(scope[id].Members) != 0 {
			t.Fatalf("missing roster-free project: %+v, %v", scope, err)
		}
		stale, ok := store.Project(id)
		if !ok || stale.Members == nil {
			t.Fatal("expected an explicit empty roster")
		}
		request, err := store.CreateProjectJoinRequest(id, 20, "viewer", "contract")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.ReviewProjectJoinRequest(request.ID, 10, false, true, "viewer"); err != nil {
			t.Fatal(err)
		}
		if ae, ok := apperr.As(store.PutProject(stale)); !ok || ae.Kind != apperr.Conflict {
			t.Fatal("join approval did not invalidate earlier roster version")
		}
		member, ok := store.Project(id)
		request, found := store.ProjectJoinRequest(request.ID)
		if !ok || !found || domain.ProjectMemberRole(member, 20) != "viewer" || request.Status != domain.JoinRequestApproved {
			t.Fatalf("review and member diverged: %+v, %+v", request, member)
		}
		now := time.Now()
		if err := store.SetProjectArchived(id, &now, 10); err != nil {
			t.Fatal(err)
		}
		for _, project := range store.Projects() {
			if project.ID == id {
				t.Fatal("archived project is still listed")
			}
		}
		if archived, found := store.Project(id); !found || archived.ArchivedAt == nil || archived.MembersVersion != member.MembersVersion {
			t.Fatalf("archiving changed project membership: %+v", archived)
		}
		if err := store.SetProjectArchived(id, nil, 0); err != nil {
			t.Fatal(err)
		}
		if restored, found := store.Project(id); !found || restored.ArchivedAt != nil || restored.MembersVersion != member.MembersVersion {
			t.Fatalf("restore changed membership or failed: %+v", restored)
		}
	})
}
