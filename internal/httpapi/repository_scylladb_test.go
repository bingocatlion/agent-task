// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runstore/scylladb"

	"github.com/gin-gonic/gin"
)

func TestScyllaExecutionRepositoryHTTPDefaultAndCrossProjectMove(t *testing.T) {
	ctx, writer, reader, keyspace := newScyllaHTTPFixture(t)
	accounts, err := scylladb.OpenAccountsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := scylladb.OpenTokensRepo(ctx, reader, keyspace, accounts)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := scylladb.OpenProjectsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	otherProjects, err := scylladb.OpenProjectsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	repositories, err := scylladb.OpenRepositoriesRepo(ctx, reader, keyspace, projects)
	if err != nil {
		t.Fatal(err)
	}
	credentials, err := scylladb.OpenProjectCredentialsRepo(ctx, reader, keyspace, projects, accounts)
	if err != nil {
		t.Fatal(err)
	}
	user := func(label string, admin bool) (int64, map[string]string) {
		t.Helper()
		login := "scylla-repository-http-" + label
		account, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || account.ID <= 0 {
			t.Fatalf("create fixture account: %v", err)
		}
		if admin {
			if err := accounts.SetUserPlatformRole(account.ID, domain.PlatformRoleAdmin); err != nil {
				t.Fatal(err)
			}
		}
		raw, err := newAPIToken()
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256([]byte(raw))
		if err := tokens.PutAPIToken(domain.APIToken{ID: login, UserID: account.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
			t.Fatal(err)
		}
		return account.ID, map[string]string{"Authorization": "Bearer " + raw}
	}
	ownerA, authA := user("owner-a", false)
	ownerB, authB := user("owner-b", false)
	viewer, authViewer := user("viewer", false)
	_, authAdmin := user("admin", true)
	const source, destination = "scylla-repository-source", "scylla-repository-destination"
	if err := otherProjects.PutProject(domain.Project{ID: source, Name: "Source project", OwnerID: ownerA,
		Members: []domain.ProjectMember{{UserID: viewer, Role: domain.ProjectRoleViewer}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := otherProjects.PutProject(domain.Project{ID: destination, Name: "Destination project", OwnerID: ownerB}); err != nil {
		t.Fatal(err)
	}
	d := &deps{fixedExecution: true, accountStore: accounts, tokenStore: tokens, projectAccess: projects,
		projectSettings: projects, repositoryStore: repositories, credentialStore: credentials}
	api := gin.New()
	api.Use((&tokenHandlers{deps: d}).userAccessAuth(), d.assetWriteGuard())
	registerFixedProjectRoutes(api, &projectsHandlers{deps: d, store: projects}, &projectCredentialsHandlers{deps: d})
	registerFixedRepositoryRoutes(api, &catalogHandlers{deps: d})
	check := func(method, path string, body any, token map[string]string, status int) []byte {
		t.Helper()
		response := requestWithHeaders(t, api, method, path, body, token)
		if response.Code != status {
			t.Fatalf("%s %s received %d, want %d: %s", method, path, response.Code, status, response.Body.String())
		}
		return response.Body.Bytes()
	}
	const repositoryPath = "/api/repositories"
	const repositoryID = "scylla-http-repository"
	const cloneURL = "https://git.example.invalid/team/fixture.git"
	const projectPath = "/api/projects"
	input := map[string]string{"id": repositoryID, "projectId": source, "repoUrl": cloneURL}
	check(http.MethodPost, repositoryPath, input, authViewer, http.StatusForbidden)
	check(http.MethodPost, repositoryPath, input, authB, http.StatusForbidden)
	var created domain.Repository
	if err := json.Unmarshal(check(http.MethodPost, repositoryPath, input, authA, http.StatusOK), &created); err != nil ||
		created.ID != repositoryID || created.ProjectID != source || created.CloneURL != cloneURL {
		t.Fatal("repository creation did not retain the source project and clone URL")
	}
	check(http.MethodGet, repositoryPath+"/"+repositoryID, nil, authViewer, http.StatusOK)
	check(http.MethodGet, repositoryPath+"/"+repositoryID, nil, authB, http.StatusForbidden)
	loadProject := func(id string) domain.Project {
		t.Helper()
		project, found := otherProjects.Project(id)
		if !found {
			t.Fatalf("read fixture project %s from the other connection", id)
		}
		return project
	}
	projectA := loadProject(source)
	projectA.DefaultRepositoryID = repositoryID
	check(http.MethodPut, projectPath, projectA, authA, http.StatusOK)
	assertDefault := func(project domain.Project) {
		t.Helper()
		chosen, err := d.dispatchRepositories(ctx, domain.Issue{ProjectID: project.ID}, project)
		if err != nil || len(chosen) != 1 || chosen[0].ID != repositoryID || chosen[0].ProjectID != project.ID || chosen[0].CloneURL != cloneURL {
			t.Fatalf("dispatch default did not resolve the current project repository: %s, %v", project.ID, err)
		}
	}
	assertDefault(loadProject(source))
	input["projectId"] = destination
	check(http.MethodPut, repositoryPath, input, authA, http.StatusForbidden)
	var moved domain.Repository
	if err := json.Unmarshal(check(http.MethodPut, repositoryPath, input, authAdmin, http.StatusOK), &moved); err != nil ||
		moved.ID != created.ID || moved.ProjectID != destination || !moved.CreatedAt.Equal(created.CreatedAt) {
		t.Fatal("transfer did not preserve the repository's original identity")
	}
	if loadProject(source).DefaultRepositoryID != "" {
		t.Fatal("transfer did not clear the original project's default repository")
	}
	check(http.MethodGet, repositoryPath+"/"+repositoryID, nil, authViewer, http.StatusForbidden)
	var visible []domain.Repository
	if err := json.Unmarshal(check(http.MethodGet, repositoryPath, nil, authB, http.StatusOK), &visible); err != nil ||
		len(visible) != 1 || visible[0].ID != repositoryID || visible[0].ProjectID != destination {
		t.Fatal("repository listing did not return exactly one destination binding")
	}
	check(http.MethodPut, projectPath, projectA, authA, http.StatusBadRequest)
	if _, err := d.dispatchRepositories(ctx, domain.Issue{ProjectID: source}, projectA); err == nil {
		t.Fatal("a stale source project snapshot allowed dispatch to the moved repository")
	}
	projectB := loadProject(destination)
	projectB.DefaultRepositoryID = repositoryID
	check(http.MethodPut, projectPath, projectB, authB, http.StatusOK)
	assertDefault(loadProject(destination))
	check(http.MethodDelete, repositoryPath+"?id="+repositoryID, nil, authA, http.StatusForbidden)
	check(http.MethodDelete, repositoryPath+"?id="+repositoryID, nil, authB, http.StatusOK)
	if loadProject(destination).DefaultRepositoryID != "" {
		t.Fatal("deleting the destination repository left a default behind")
	}
	check(http.MethodGet, repositoryPath+"/"+repositoryID, nil, authB, http.StatusNotFound)
}
