// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"

	"github.com/gin-gonic/gin"
)

func TestMongoExecutionHTTPAccountsTokensAndRunnerOwnership(t *testing.T) {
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
	runners, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	const sessionSecret = "fixture-signing-key-only-for-Mongo-auth-tests"
	t.Setenv("AGENTFLOW_SESSION_SECRET", sessionSecret)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_TRUST_IDENTITY_HEADERS", "false")
	t.Setenv("AGENTFLOW_SSO_APP_TOKEN", "")
	t.Setenv("AGENTFLOW_SSO_LOGIN_URL", "")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	t.Setenv("AGENTFLOW_ALLOW_SIGNUP", "true")
	t.Setenv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN", "")
	d := &deps{accountStore: accounts, tokenStore: tokens, runnerStore: runners, projectAccess: projects}
	authHandlers := &authHandlers{deps: d}
	tokenHandlers := &tokenHandlers{deps: d}
	projectHandlers := &projectsHandlers{deps: d, store: projects}
	runnerHandlers := &runnersHandlers{deps: d, runnerBindCodes: map[string]runnerBindCode{}}
	router := gin.New()
	router.Use(tokenHandlers.userAccessAuth())
	router.POST("/api/auth/register", authHandlers.authRegister)
	router.POST("/api/auth/password", authHandlers.authPassword)
	router.GET("/api/auth/current", authHandlers.authCurrent)
	router.GET("/api/auth/tokens", tokenHandlers.authTokens)
	router.POST("/api/auth/tokens", tokenHandlers.authTokens)
	router.DELETE("/api/auth/tokens/:id", tokenHandlers.authToken)
	router.POST("/api/runners/register", runnerHandlers.runnerRegister)
	router.GET("/api/projects", projectHandlers.projects)
	router.PUT("/api/projects", projectHandlers.projects)
	router.GET("/api/projects/:id/business-domain", projectHandlers.businessDomainAssignment)
	call := func(method, path string, data any, creds map[string]string, status int) *httptest.ResponseRecorder {
		t.Helper()
		headers := map[string]string{"Origin": "http://example.com"}
		for name, value := range creds {
			headers[name] = value
		}
		rec := requestWithHeaders(t, router, method, path, data, headers)
		if rec.Code != status {
			t.Fatalf("%s %s returned %d, want %d", method, path, rec.Code, status)
		}
		return rec
	}
	const password = "fixture-local-login-only"
	register := func(login string, admin bool) (int64, map[string]string) {
		t.Helper()
		rec := call(http.MethodPost, "/api/auth/register", map[string]string{"login": login, "password": password}, nil, http.StatusOK)
		var result struct {
			User  auth.User `json:"user"`
			Admin bool      `json:"admin"`
		}
		cookies := rec.Result().Cookies()
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil || result.User.ID <= 0 || result.Admin != admin || len(cookies) != 1 || !cookies[0].HttpOnly {
			t.Fatalf("registration did not issue the expected identity and cookie: %v", err)
		}
		return result.User.ID, map[string]string{"Cookie": cookies[0].Name + "=" + cookies[0].Value}
	}
	adminID, adminCookie := register("Fixture-Admin", true)
	memberID, memberCookie := register("Fixture-Member", false)
	login := call(http.MethodPost, "/api/auth/password", map[string]string{"login": "FIXTURE-MEMBER", "password": password}, nil, http.StatusOK)
	if cookies := login.Result().Cookies(); len(cookies) != 1 || !cookies[0].HttpOnly {
		t.Fatal("case-insensitive password login did not issue a secure session cookie")
	}
	call(http.MethodPost, "/api/auth/password", map[string]string{"login": "FIXTURE-MEMBER", "password": "fixture-wrong-password"}, nil, http.StatusUnauthorized)
	project := domain.Project{ID: "fixture-team", Name: "Fixture team", OwnerID: memberID}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	project, ok := projects.Project(project.ID)
	if !ok {
		t.Fatal("project missing")
	}
	project.Members = []domain.ProjectMember{{UserID: adminID, Role: domain.ProjectRoleViewer}}
	call(http.MethodPut, "/api/projects", project, adminCookie, http.StatusOK)
	call(http.MethodGet, "/api/projects/fixture-team/business-domain", nil, adminCookie, http.StatusOK)
	if err := accounts.SetUserPlatformRole(adminID, ""); err != nil {
		t.Fatal(err)
	}
	call(http.MethodGet, "/api/projects/fixture-team/business-domain", nil, adminCookie, http.StatusForbidden)
	current := call(http.MethodGet, "/api/auth/current", nil, adminCookie, http.StatusOK)
	var refreshed struct{ User auth.User }
	if err := json.Unmarshal(current.Body.Bytes(), &refreshed); err != nil || refreshed.User.ID != adminID || refreshed.User.IsPlatformAdmin {
		t.Fatal("stale signed administrator role survived the active account role change")
	}
	forged, err := auth.SignUser(&auth.User{ID: memberID, LoginName: "Fixture-Admin", AuthTime: time.Now().UTC()}, sessionSecret)
	if err != nil {
		t.Fatal(err)
	}
	call(http.MethodGet, "/api/projects", nil, map[string]string{"Cookie": authCookieName + "=" + forged}, http.StatusUnauthorized)

	create := call(http.MethodPost, "/api/auth/tokens", map[string]any{"name": "runner access", "expiresInDays": 1}, memberCookie, http.StatusCreated)
	var issued struct {
		Token    string          `json:"token"`
		Metadata domain.APIToken `json:"metadata"`
	}
	if err := json.Unmarshal(create.Body.Bytes(), &issued); err != nil || !strings.HasPrefix(issued.Token, "afp_") || issued.Metadata.UserID != memberID {
		t.Fatalf("authenticated token creation failed: %v", err)
	}
	digest := sha256.Sum256([]byte(issued.Token))
	digestHex := hex.EncodeToString(digest[:])
	listed := call(http.MethodGet, "/api/auth/tokens", nil, memberCookie, http.StatusOK)
	if strings.Contains(create.Body.String(), digestHex) || strings.Contains(listed.Body.String(), digestHex) || strings.Contains(listed.Body.String(), issued.Token) {
		t.Fatal("token response disclosed authentication material outside its initial issuance")
	}
	bearer := map[string]string{"Authorization": "Bearer " + issued.Token}
	call(http.MethodPost, "/api/auth/tokens", map[string]string{"name": "nested"}, bearer, http.StatusUnauthorized)
	registration := call(http.MethodPost, "/api/runners/register", map[string]string{"name": "fixture machine"}, bearer, http.StatusOK)
	var machine struct {
		ID string `json:"runnerId"`
	}
	if err := json.Unmarshal(registration.Body.Bytes(), &machine); err != nil || machine.ID == "" {
		t.Fatalf("Runner did not return its machine identity: %v", err)
	}
	if row, found := runners.Runner(machine.ID); !found || row.OwnerUserID != memberID {
		t.Fatal("Runner registered with a personal token has the wrong account owner")
	}
	path := "/api/auth/tokens/" + issued.Metadata.ID
	call(http.MethodDelete, path, nil, adminCookie, http.StatusNotFound)
	call(http.MethodDelete, path, nil, bearer, http.StatusUnauthorized)
	call(http.MethodDelete, path, nil, memberCookie, http.StatusOK)
	call(http.MethodGet, "/api/projects", nil, bearer, http.StatusUnauthorized)
}
