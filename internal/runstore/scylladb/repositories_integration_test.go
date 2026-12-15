// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionRepositoryScopeDefaultAndLocalPaths(t *testing.T) {
	ctx, first, second := openScyllaRepositoryPair(t)
	const alpha, zeta = "alpha-repo-project", "zeta-repo-project"
	owner, other, admin := repositorystore.Actor{UserID: 10}, repositorystore.Actor{UserID: 20}, repositorystore.Actor{UserID: 30, PlatformAdmin: true}
	putRepositoryTestProject(t, first.projects, domain.Project{
		ID: alpha, OwnerID: owner.UserID, Description: "keep project settings",
		Members: []domain.ProjectMember{{UserID: 50, Role: domain.ProjectRoleMaintainer}},
	})
	putRepositoryTestProject(t, first.projects, domain.Project{ID: zeta, OwnerID: other.UserID})
	proposed := repositoryTestDefinition("app", alpha, "Backend")
	withToken := proposed
	withToken.GitToken = "fixture-credential"
	_, err := first.SaveRepository(ctx, withToken, domain.Repository{}, owner)
	requireRepositoryTestError(t, err, apperr.Invalid)
	withCredentials := proposed
	withCredentials.CloneURL = "https://user:secret@git.example.test/private.git"
	_, err = second.SaveRepository(ctx, withCredentials, domain.Repository{}, owner)
	requireRepositoryTestError(t, err, apperr.Invalid)
	_, err = second.SaveRepository(ctx, proposed, domain.Repository{}, other)
	requireRepositoryTestError(t, err, apperr.Forbidden)
	_, err = second.SaveRepository(ctx, proposed, domain.Repository{}, repositorystore.Actor{UserID: 50})
	requireRepositoryTestError(t, err, apperr.Forbidden)
	if _, found, err := first.currentRepositoryDirectory(ctx, proposed.ID); err != nil || found {
		t.Fatalf("an unauthorized or invalid create reserved repository authority: %v", err)
	}

	withLocal := proposed
	withLocal.LocalPath = "/srv/application-checkout"
	_, err = first.SaveRepository(ctx, withLocal, domain.Repository{}, owner)
	requireRepositoryTestError(t, err, apperr.Forbidden)
	created, err := first.SaveRepository(ctx, withLocal, domain.Repository{}, admin)
	if err != nil || created.CreatedAt.IsZero() || created.LocalPath != withLocal.LocalPath {
		t.Fatalf("platform administrator did not store the local path: %v", err)
	}
	edit := created
	edit.Name = "Backend updated"
	if edit.LocalPath == "" {
		t.Fatal("test did not receive the stored local path")
	}
	saved, err := second.SaveRepository(ctx, edit, created, owner)
	if err != nil || !saved.CreatedAt.Equal(created.CreatedAt) || !saved.UpdatedAt.After(created.UpdatedAt) || saved.Name != edit.Name {
		t.Fatalf("owner could not preserve local path during ordinary edit: %v", err)
	}
	editedPath := saved
	editedPath.LocalPath = "/srv/another-checkout"
	_, err = first.SaveRepository(ctx, editedPath, saved, owner)
	requireRepositoryTestError(t, err, apperr.Forbidden)
	_, err = first.SaveRepository(ctx, edit, created, owner)
	requireRepositoryTestError(t, err, apperr.Conflict)

	otherRepo, err := first.SaveRepository(ctx, repositoryTestDefinition("alpha", alpha, "Aaa"), domain.Repository{}, owner)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := first.SaveRepository(ctx, repositoryTestDefinition("foreign", zeta, "Aaa"), domain.Repository{}, other)
	if err != nil {
		t.Fatal(err)
	}
	if list := second.Repositories(); len(list) != 3 || list[0].ID != otherRepo.ID || list[1].ID != saved.ID || list[2].ID != foreign.ID {
		t.Fatalf("catalog omitted an authoritative repository or sorted it outside its scope: %v", list)
	}
	project, ok := second.projects.Project(alpha)
	if !ok {
		t.Fatal("project settings missing")
	}
	project.DefaultRepositoryID = foreign.ID
	requireRepositoryTestError(t, second.projects.PutProjectForRepositoryActor(project, owner), apperr.Invalid)
	project.DefaultRepositoryID = saved.ID
	requireRepositoryTestError(t, second.projects.PutProjectForRepositoryActor(project, other), apperr.Forbidden)
	if err := second.projects.PutProjectForRepositoryActor(project, owner); err != nil {
		t.Fatal(err)
	}
	if repo, found, err := first.DefaultRepository(ctx, alpha); err != nil || !found || repo.ID != saved.ID || repo.ProjectID != alpha {
		t.Fatalf("project default lookup did not return the bound repository: %v, %v", repo, err)
	}
	archive := time.Now()
	if err := first.projects.SetProjectArchived(alpha, &archive, owner.UserID); err != nil {
		t.Fatal(err)
	}
	if _, found, err := second.DefaultRepository(ctx, alpha); err != nil || found {
		t.Fatalf("archived project returned a runnable default: %v", err)
	}
	requireRepositoryTestError(t, second.DeleteScopedRepository(ctx, saved, admin), apperr.Forbidden)
	if err := second.projects.SetProjectArchived(alpha, nil, owner.UserID); err != nil {
		t.Fatal(err)
	}
	if err := second.DeleteScopedRepository(ctx, saved, owner); err != nil {
		t.Fatal(err)
	}
	if _, found := first.Repository(saved.ID); found {
		t.Fatal("directory candidate remained visible after authoritative deletion")
	}
	if _, found, err := first.DefaultRepository(ctx, alpha); err != nil || found {
		t.Fatalf("deleted default remained runnable: %v", err)
	}
	raw, found, err := first.readRepositoryProject(ctx, alpha)
	if err != nil || !found {
		t.Fatalf("project authority missing after deletion: %v", err)
	}
	settings, err := raw.fullProject()
	if err != nil || settings.DefaultRepositoryID != "" || settings.Description != "keep project settings" {
		t.Fatalf("repository deletion did not atomically clear only the matching default: %v", err)
	}
	catalog, err := readRepositoryCatalog(raw)
	if err != nil || !catalog[saved.ID].Deleted || catalog[otherRepo.ID].Deleted ||
		bytes.Contains(raw.repositories, []byte(withLocal.LocalPath)) ||
		bytes.Contains(raw.repositories, []byte("fixture-credential")) {
		t.Fatalf("deleted credentials, path, or unrelated repository state was retained incorrectly: %v", err)
	}
}

func TestScyllaExecutionRepositoryConcurrentIdentityAndRecreation(t *testing.T) {
	ctx, first, second := openScyllaRepositoryPair(t)
	const a, b = "repo-race-alpha", "repo-race-beta"
	actor := repositorystore.Actor{UserID: 10}
	putRepositoryTestProject(t, first.projects, domain.Project{ID: a, OwnerID: actor.UserID})
	putRepositoryTestProject(t, first.projects, domain.Project{ID: b, OwnerID: actor.UserID})
	l, rr := repositoryTestDefinition("race-key", a, "Alpha"), repositoryTestDefinition("race-key", b, "Beta")
	created := raceRepositoryWrites(t, func() (domain.Repository, error) {
		return first.SaveRepository(ctx, l, domain.Repository{}, actor)
	}, func() (domain.Repository, error) {
		return second.SaveRepository(ctx, rr, domain.Repository{}, actor)
	})
	head, found, err := first.currentRepositoryDirectory(ctx, created.ID)
	if err != nil || !found || head.projectID != created.ProjectID {
		t.Fatalf("candidate won without the published authority: %v", err)
	}
	if list := second.Repositories(); len(list) != 1 || list[0].ID != created.ID || list[0].ProjectID != created.ProjectID {
		t.Fatalf("competing create exposed more than one project identity: %v", list)
	}
	edit1, edit2 := created, created
	edit1.Name, edit2.Name = "from first", "from second"
	edited := raceRepositoryWrites(t, func() (domain.Repository, error) {
		return first.SaveRepository(ctx, edit1, created, actor)
	}, func() (domain.Repository, error) {
		return second.SaveRepository(ctx, edit2, created, actor)
	})
	if current, found := second.Repository(created.ID); !found || current.Name != edited.Name {
		t.Fatal("concurrent update did not preserve the exact winning repository")
	}
	project, ok := first.projects.Project(edited.ProjectID)
	if !ok {
		t.Fatal("owning project missing before delete")
	}
	project.DefaultRepositoryID = edited.ID
	begin, outcomes := make(chan struct{}), make(chan error, 2)
	go func() {
		<-begin
		outcomes <- first.projects.PutProjectForRepositoryActor(project, actor)
	}()
	go func() {
		<-begin
		outcomes <- second.DeleteScopedRepository(ctx, edited, actor)
	}()
	close(begin)
	for range 2 {
		if err := <-outcomes; err != nil && !projectErrorKind(err, apperr.Invalid) && !projectErrorKind(err, apperr.Conflict) {
			t.Fatalf("default and deletion race returned an unexpected error: %v", err)
		}
	}
	if current, found := second.projects.Project(edited.ProjectID); !found || current.DefaultRepositoryID != "" {
		t.Fatal("stale default update restored a deleted repository pointer")
	}
	if _, found := first.Repository(edited.ID); found {
		t.Fatal("repository remained after acknowledged delete")
	}

	target := b
	if edited.ProjectID == b {
		target = a
	}
	proposed := repositoryTestDefinition(edited.ID, target, "Recreated after deletion")
	recreated, err := first.SaveRepository(ctx, proposed, domain.Repository{}, actor)
	if err != nil || recreated.ProjectID != target {
		t.Fatalf("authoritative tombstone did not allow ID reconciliation and safe recreation: %v", err)
	}
	newHead, found, err := second.currentRepositoryDirectory(ctx, recreated.ID)
	if err != nil || !found || newHead.projectID != target || head.scope == newHead.scope {
		t.Fatalf("ID reuse did not install a new project scope: %v", err)
	}
	requireRepositoryTestError(t, second.DeleteScopedRepository(ctx, edited, actor), apperr.Conflict)
	_, err = second.SaveRepository(ctx, edit1, created, actor)
	requireRepositoryTestError(t, err, apperr.Conflict)
	if current, found := second.Repository(recreated.ID); !found || current.ProjectID != target || current.Name != recreated.Name {
		t.Fatal("previous scope was able to overwrite the re-created repository")
	}
}

func TestScyllaExecutionRepositoryDirectoryCandidateIsNotAuthority(t *testing.T) {
	ctx, first, second := openScyllaRepositoryPair(t)
	const projectID, otherID, repositoryID = "prepared-repo-project", "another-repo-project", "staged-before-crash"
	owner := repositorystore.Actor{UserID: 10}
	putRepositoryTestProject(t, first.projects, domain.Project{ID: projectID, OwnerID: owner.UserID})
	putRepositoryTestProject(t, first.projects, domain.Project{ID: otherID, OwnerID: owner.UserID})
	if applied, err := first.reserveNewRepositoryDirectory(ctx, repositoryDirectoryRow{}, repositoryID, projectID); err != nil || !applied {
		t.Fatalf("could not create an interrupted staged directory candidate: %v", err)
	}
	if _, found := second.Repository(repositoryID); found || len(second.Repositories()) != 0 {
		t.Fatal("unconfirmed directory candidate became a repository")
	}
	project, ok := first.projects.Project(projectID)
	if !ok {
		t.Fatal("missing project before setting default")
	}
	project.DefaultRepositoryID = repositoryID
	requireRepositoryTestError(t, second.projects.PutProjectForRepositoryActor(project, owner), apperr.Invalid)
	_, err := second.SaveRepository(ctx, repositoryTestDefinition(repositoryID, otherID, "Wrong project"), domain.Repository{}, owner)
	requireRepositoryTestError(t, err, apperr.Conflict)
	saved, err := second.SaveRepository(ctx, repositoryTestDefinition(repositoryID, projectID, "Resumed"), domain.Repository{}, owner)
	if err != nil || saved.ProjectID != projectID {
		t.Fatalf("original project could not recover candidate after writer interruption: %v", err)
	}
	if current, found := first.Repository(saved.ID); !found || current.Name != saved.Name {
		t.Fatal("recovered repository was absent after the project CAS")
	}
}

func openScyllaRepositoryPair(t *testing.T) (context.Context, *RepositoriesRepo, *RepositoriesRepo) {
	t.Helper()
	ctx, primary, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, primary, keyspace, true); err != nil {
		t.Fatal(err)
	}
	secondary, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(secondary.Close)
	open := func(session *gocql.Session) *RepositoriesRepo {
		t.Helper()
		projects, err := OpenProjectsRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		repos, err := OpenRepositoriesRepo(ctx, session, keyspace, projects)
		if err != nil {
			t.Fatal(err)
		}
		return repos
	}
	return ctx, open(primary), open(secondary)
}

func repositoryTestDefinition(id, projectID, name string) domain.Repository {
	return domain.Repository{ID: id, ProjectID: projectID, Name: name, Provider: domain.RepositoryProviderHTTPS,
		CloneURL: "https://git.example.test/fixtures/" + id + ".git", DefaultBranch: "main"}
}

func putRepositoryTestProject(t *testing.T, repo *ProjectsRepo, project domain.Project) {
	t.Helper()
	if err := repo.PutProject(project); err != nil {
		t.Fatal(err)
	}
}

func requireRepositoryTestError(t *testing.T, err error, kind apperr.Kind) {
	t.Helper()
	if !projectErrorKind(err, kind) {
		t.Fatalf("wanted repository error kind %v, got %v", kind, err)
	}
}

func raceRepositoryWrites(t *testing.T, operations ...func() (domain.Repository, error)) domain.Repository {
	t.Helper()
	type outcome struct {
		repo domain.Repository
		err  error
	}
	start, outcomes := make(chan struct{}), make(chan outcome, len(operations))
	for _, operation := range operations {
		go func() {
			<-start
			repo, err := operation()
			outcomes <- outcome{repo, err}
		}()
	}
	close(start)
	var winner domain.Repository
	winners := 0
	for range operations {
		result := <-outcomes
		if result.err != nil {
			requireRepositoryTestError(t, result.err, apperr.Conflict)
			continue
		}
		winner, winners = result.repo, winners+1
	}
	if winners != 1 {
		t.Fatalf("expected one winner using the same repository snapshot, got %d", winners)
	}
	return winner
}
