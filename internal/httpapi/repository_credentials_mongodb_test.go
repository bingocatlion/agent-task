// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"

	"github.com/gin-gonic/gin"
)

func TestMongoExecutionRepositoryCredentialHTTP(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	accounts, err := executionmongo.OpenAccountsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := executionmongo.OpenTokensRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	repositories, err := executionmongo.OpenRepositoriesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	credentials, err := executionmongo.OpenProjectCredentialsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_PROJECT_CREDENTIAL_KEY", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	createUser := func(login string) (int64, map[string]string) {
		t.Helper()
		user, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil {
			t.Fatal(err)
		}
		raw := "repo-credential-fixture-" + login
		digest := sha256.Sum256([]byte(raw))
		if err := tokens.PutAPIToken(domain.APIToken{ID: login, UserID: user.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
			t.Fatal(err)
		}
		return user.ID, map[string]string{"Authorization": "Bearer " + raw}
	}

	owner, ownerAuth := createUser("repository-owner")
	member, memberAuth := createUser("repository-member")
	viewer, viewerAuth := createUser("repository-viewer")
	project := domain.Project{ID: "repo-credential-project", Name: "Repository fixture", OwnerID: owner, Members: []domain.ProjectMember{
		{UserID: member, Role: domain.ProjectRoleMember}, {UserID: viewer, Role: domain.ProjectRoleViewer},
	}}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	d := &deps{accountStore: accounts, tokenStore: tokens, projectAccess: projects, projectSettings: projects,
		repositoryStore: repositories, credentialStore: credentials}
	catalog := &catalogHandlers{deps: d}
	vault := &projectCredentialsHandlers{deps: d}
	router := gin.New()
	router.Use((&tokenHandlers{deps: d}).userAccessAuth(), d.assetWriteGuard())
	router.POST("/api/repositories", catalog.repositories)
	router.GET("/api/repositories/:id", catalog.repository)
	router.DELETE("/api/repositories", catalog.repositories)
	router.GET("/api/projects/:id/credentials", vault.list)
	router.POST("/api/projects/:id/credentials", vault.save)
	router.PUT("/api/projects/:id/credentials/:credentialId", vault.save)
	router.DELETE("/api/projects/:id/credentials/:credentialId", vault.delete)

	const repoPath = "/api/repositories"
	const repoID = "repository-http"
	const clone = "https://git.example.invalid/scoped/fixture.git"
	payload := map[string]any{"id": repoID, "projectId": project.ID, "repoUrl": clone}
	rec := requestWithHeaders(t, router, http.MethodPost, repoPath, payload, memberAuth)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("member created repository: %d", rec.Code)
	}
	rec = requestWithHeaders(t, router, http.MethodPost, repoPath, payload, ownerAuth)
	if rec.Code != http.StatusOK {
		t.Fatalf("owner repository create: %d %s", rec.Code, rec.Body.String())
	}
	rec = requestWithHeaders(t, router, http.MethodGet, repoPath+"/"+repoID, nil, viewerAuth)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), clone) {
		t.Fatalf("viewer repository read: %d", rec.Code)
	}
	project, _ = projects.Project(project.ID)
	project.DefaultRepositoryID = repoID
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	bound, err := d.dispatchRepositories(ctx, domain.Issue{ProjectID: project.ID}, project)
	if err != nil || len(bound) != 1 || repositoryRunContext(bound[0]).CloneURL != clone {
		t.Fatalf("dispatch did not use selected Mongo default: %v", err)
	}

	uri := "/api/projects/" + project.ID + "/credentials"
	secret := "fixture-private-env-value"
	input := domain.ProjectCredentialInput{Name: "Fixture", Kind: domain.ProjectCredentialToken,
		Fields: []domain.ProjectCredentialVariableInput{{Name: "APP_FIXTURE_TOKEN", Value: &secret}}}
	rec = requestWithHeaders(t, router, http.MethodPost, uri, input, memberAuth)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("member mutated credential: %d", rec.Code)
	}
	rec = requestWithHeaders(t, router, http.MethodPost, uri, input, ownerAuth)
	if rec.Code != http.StatusCreated || strings.Contains(rec.Body.String(), secret) {
		t.Fatalf("owner credential create or metadata redaction failed: %d", rec.Code)
	}
	var created domain.ProjectCredential
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil || created.ID == "" {
		t.Fatalf("credential identity: %v", err)
	}
	rec = requestWithHeaders(t, router, http.MethodGet, uri, nil, memberAuth)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "APP_FIXTURE_TOKEN") ||
		strings.Contains(rec.Body.String(), secret) || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("member credential metadata or response protection failed: %d", rec.Code)
	}
	rec = requestWithHeaders(t, router, http.MethodGet, uri, nil, viewerAuth)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer read credential metadata: %d", rec.Code)
	}
	rec = requestWithHeaders(t, router, http.MethodDelete, uri+"/"+created.ID, nil, ownerAuth)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("owner credential delete: %d", rec.Code)
	}
	rec = requestWithHeaders(t, router, http.MethodDelete, repoPath+"?id="+repoID, nil, ownerAuth)
	if rec.Code != http.StatusOK {
		t.Fatalf("owner repository delete: %d", rec.Code)
	}
	if latest, ok := projects.Project(project.ID); !ok || latest.DefaultRepositoryID != "" {
		t.Fatal("HTTP repository delete left a dangling default")
	}
}
