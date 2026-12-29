// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"errors"
	"net/http"
	"os"
	"testing"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/repositorystore"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"

	"gorm.io/gorm"
)

func TestRepositoryCommandsUseSelectedStorage(t *testing.T) {
	testRepositoryCommandsUseSelectedStorage(t, cvAStore(t))
}

func TestMySQLRepositoryCommandsUseSelectedStorage(t *testing.T) {
	t.Setenv("AGENTFLOW_TEST_MYSQL_DSN", os.Getenv("MANTIS_TEST_MYSQL_REPOSITORY_COMMANDS_DSN"))
	testRepositoryCommandsUseSelectedStorage(t, openSelectedMySQLFixture(t))
}

func TestPostgresRepositoryCommandsUseSelectedStorage(t *testing.T) {
	t.Setenv("MANTIS_EXECUTION_TEST_POSTGRES_CATALOG_DSN", os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_REPOSITORY_COMMANDS_DSN"))
	testRepositoryCommandsUseSelectedStorage(t, openSelectedPostgresFixture(t))
}

func testRepositoryCommandsUseSelectedStorage(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "repository-selected-storage-test")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	primary := cvAStore(t)
	owner := domain.User{ID: 4431, LoginName: "selected-repository-owner"}
	other := domain.User{ID: 4432, LoginName: "selected-repository-next-owner"}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	const (
		projectID = "selected-repository-project"
		nextID    = "selected-repository-transfer"
		repoID    = "selected-repository-shared-id"
		primaryID = "selected-repository-primary-only"
		path      = "/api/repositories"
	)
	must(primary.PutUser(domain.User{ID: owner.ID, LoginName: "primary-repository-owner"}))
	must(selected.PutUser(owner))
	must(selected.PutUser(other))
	must(selected.PutProject(domain.Project{ID: nextID, Name: "Transfer project", OwnerID: owner.ID}))
	for _, fixture := range []struct {
		store *repo.Store
		name  string
	}{
		{primary, "Primary repository"},
		{selected, "Selected repository"},
	} {
		must(fixture.store.PutProject(domain.Project{ID: projectID, Name: fixture.name, OwnerID: owner.ID, DefaultRepositoryID: repoID}))
		must(fixture.store.PutRepository(domain.Repository{ID: repoID, ProjectID: projectID, Name: fixture.name,
			CloneURL: "https://github.com/acme/storage-fixture.git", DefaultBranch: "main"}))
	}
	must(primary.PutRepository(domain.Repository{ID: primaryID, ProjectID: projectID, Name: "Primary only"}))

	build := func(repositories repositorystore.Reader) http.Handler {
		t.Helper()
		router, background := NewWithNotificationsAndBackground(t.Context(), primary,
			engine.New(primary, runtime.NewManager(t.TempDir())), tracker.NewService(), "", "", notification.New(primary),
			BackgroundOptions{ExecutionStorage: ExecutionHTTPStorage{
				Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo, Repositories: repositories,
			}})
		t.Cleanup(background.Stop)
		return router
	}
	router := build(selected.CatalogRepo)
	body := func(id, project, name string) map[string]string {
		return map[string]string{"id": id, "projectId": project, "name": name,
			"repoUrl": "https://github.com/acme/storage-fixture", "defaultBranch": "main"}
	}

	t.Run("primary only id", func(t *testing.T) {
		requestJSONAuthed[map[string]any](t, router, owner, http.MethodDelete, path+"?id="+primaryID, nil, http.StatusOK)
		if _, found := primary.Repository(primaryID); !found {
			t.Fatal("a selected-scope request deleted a repository only present in the primary database")
		}
	})
	t.Run("read-only catalog cannot write", func(t *testing.T) {
		readOnly := build(struct{ repositorystore.Reader }{selected.CatalogRepo})
		requestJSONAuthed[map[string]any](t, readOnly, owner, http.MethodPut, path, body(repoID, projectID, "Unexpected update"), http.StatusServiceUnavailable)
		requestJSONAuthed[map[string]any](t, readOnly, owner, http.MethodDelete, path+"?id="+repoID, nil, http.StatusServiceUnavailable)
	})
	t.Run("update and move", func(t *testing.T) {
		got := requestJSONAuthed[domain.Repository](t, router, owner, http.MethodPut, path, body(repoID, projectID, "Edited selected repository"), http.StatusOK)
		unchanged, _ := primary.Repository(repoID)
		if got.Name != "Edited selected repository" || unchanged.Name != "Primary repository" {
			t.Fatalf("repository edit crossed the storage boundary: selected=%q primary=%q", got.Name, unchanged.Name)
		}
		got = requestJSONAuthed[domain.Repository](t, router, owner, http.MethodPut, path, body(repoID, nextID, "Moved repository"), http.StatusOK)
		source, _ := selected.Project(projectID)
		unchangedProject, _ := primary.Project(projectID)
		if got.ProjectID != nextID || source.DefaultRepositoryID != "" || unchangedProject.DefaultRepositoryID != repoID {
			t.Fatal("the move failed to clear only the selected source default")
		}
	})
	t.Run("stale snapshot and changed owner", func(t *testing.T) {
		actor := repositorystore.Actor{UserID: owner.ID}
		before, _ := selected.Repository(repoID)
		updated := before
		updated.Name = "Content changed after the client read"
		current, err := selected.SaveRepository(t.Context(), updated, before, actor)
		must(err)
		requireKind := func(err error, expected apperr.Kind) {
			t.Helper()
			var failure *apperr.Error
			if !errors.As(err, &failure) || failure.Kind != expected {
				t.Fatalf("expected error kind %v, got %v", expected, err)
			}
		}
		requireKind(selected.DeleteScopedRepository(t.Context(), before, actor), apperr.Conflict)
		project, _ := selected.Project(nextID)
		project.OwnerID = other.ID
		must(selected.PutProject(project))
		requireKind(selected.DeleteScopedRepository(t.Context(), current, actor), apperr.Forbidden)
		project, _ = selected.Project(nextID)
		project.OwnerID = owner.ID
		must(selected.PutProject(project))
	})
	t.Run("delete and default commit together", func(t *testing.T) {
		actor := repositorystore.Actor{UserID: owner.ID}
		project, _ := selected.Project(nextID)
		project.DefaultRepositoryID = repoID
		must(selected.PutProjectForRepositoryActor(project, actor))
		before, _ := selected.Repository(repoID)
		const callback = "repository_test_fail_default_clear"
		injected := errors.New("injected default clear failure")
		must(selected.DB.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
			if tx.Statement.Table == "projects" {
				_ = tx.AddError(injected)
			}
		}))
		err := selected.DeleteScopedRepository(t.Context(), before, actor)
		must(selected.DB.Callback().Update().Remove(callback))
		if !errors.Is(err, injected) {
			t.Fatalf("expected the injected error, got %v", err)
		}
		project, _ = selected.Project(nextID)
		if _, found := selected.Repository(repoID); !found || project.DefaultRepositoryID != repoID {
			t.Fatal("a failed default clear partially deleted the repository")
		}

		requestJSONAuthed[map[string]any](t, router, owner, http.MethodDelete, path+"?id="+repoID, nil, http.StatusOK)
		if _, found := selected.Repository(repoID); found {
			t.Fatal("the selected database retained the deleted repository")
		}
		if _, found := primary.Repository(repoID); !found {
			t.Fatal("deleting the selected repository also deleted the primary repository")
		}
		project, _ = selected.Project(nextID)
		if project.DefaultRepositoryID != "" {
			t.Fatal("deleting a repository retained the default reference")
		}
		project.DefaultRepositoryID = repoID
		if err := selected.PutProjectForRepositoryActor(project, actor); err == nil {
			t.Fatal("project settings restored a deleted default repository")
		}
	})
}
