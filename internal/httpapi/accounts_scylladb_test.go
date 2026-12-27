// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/runstore/scylladb"

	"github.com/gin-gonic/gin"
	"github.com/gocql/gocql"
)

func TestScyllaExecutionHTTPIdentityTokensAndProjectAuthority(t *testing.T) {
	ctx, writer, reader, keyspace := newScyllaHTTPFixture(t)
	accounts, err := scylladb.OpenAccountsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := scylladb.OpenProjectsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	readerAccounts, err := scylladb.OpenAccountsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	readerProjects, err := scylladb.OpenProjectsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	writerTokens, err := scylladb.OpenTokensRepo(ctx, writer, keyspace, accounts)
	if err != nil {
		t.Fatal(err)
	}
	readerTokens, err := scylladb.OpenTokensRepo(ctx, reader, keyspace, readerAccounts)
	if err != nil {
		t.Fatal(err)
	}
	const secret = "fixture-only-scylla-auth-session-signing-key"
	const password = "fixture-only-scylla-password"
	t.Setenv("AGENTFLOW_SESSION_SECRET", secret)
	t.Setenv("AGENTFLOW_ALLOW_SIGNUP", "true")
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_TRUST_IDENTITY_HEADERS", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	t.Setenv("AGENTFLOW_SSO_APP_TOKEN", "")
	t.Setenv("AGENTFLOW_SSO_LOGIN_URL", "")
	// Production auth handlers and project policy execute on independent
	// ScyllaDB connections. These probe routes only test policy outcomes.
	makeRouter := func(d *deps) *gin.Engine {
		h := &authHandlers{deps: d}
		tokens := &tokenHandlers{deps: d}
		g := gin.New()
		g.Use(tokens.userAccessAuth())
		g.POST("/api/auth/register", h.authRegister)
		g.POST("/api/auth/password", h.authPassword)
		g.GET("/api/auth/current", h.authCurrent)
		g.GET("/api/auth/tokens", tokens.authTokens)
		g.POST("/api/auth/tokens", tokens.authTokens)
		g.DELETE("/api/auth/tokens/:id", tokens.authToken)
		g.GET("/api/projects", func(c *gin.Context) {
			visible, _ := d.visibleProjectIDSet(c.Request)
			c.JSON(http.StatusOK, visible)
		})
		g.GET("/api/projects/:id", func(c *gin.Context) {
			if d.requireProjectReader(c, c.Param("id")) {
				c.Status(http.StatusNoContent)
			}
		})
		g.PUT("/api/projects/:id", func(c *gin.Context) {
			if d.requireProjectWriter(c, c.Param("id")) {
				c.Status(http.StatusNoContent)
			}
		})
		return g
	}
	first := makeRouter(&deps{fixedExecution: true, accountStore: accounts, tokenStore: writerTokens,
		projectAccess: projects, passwordAttempts: newPasswordLimiter()})
	second := makeRouter(&deps{fixedExecution: true, accountStore: readerAccounts, tokenStore: readerTokens,
		projectAccess: readerProjects, passwordAttempts: newPasswordLimiter()})
	call := func(router *gin.Engine, method, path string, payload any, credentials map[string]string, want int) *httptest.ResponseRecorder {
		t.Helper()
		headers := map[string]string{"Origin": "http://example.com"}
		for key, value := range credentials {
			headers[key] = value
		}
		response := requestWithHeaders(t, router, method, path, payload, headers)
		if response.Code != want {
			t.Fatalf("%s %s returned HTTP %d, want %d", method, path, response.Code, want)
		}
		return response
	}
	register := func(login string, admin bool) (int64, map[string]string) {
		t.Helper()
		response := call(first, http.MethodPost, "/api/auth/register", map[string]string{"login": login, "password": password}, nil, http.StatusOK)
		var result struct {
			User  auth.User `json:"user"`
			Admin bool      `json:"admin"`
		}
		cookies := response.Result().Cookies()
		if json.Unmarshal(response.Body.Bytes(), &result) != nil || result.User.ID <= 0 || result.Admin != admin ||
			len(cookies) != 1 || !cookies[0].HttpOnly {
			t.Fatal("registration did not issue the expected account and HttpOnly session")
		}
		return result.User.ID, map[string]string{"Cookie": cookies[0].Name + "=" + cookies[0].Value}
	}
	type issuedToken struct {
		Token    string          `json:"token"`
		Metadata domain.APIToken `json:"metadata"`
	}
	issueToken := func(cookie map[string]string, userID int64) (issuedToken, string) {
		t.Helper()
		response := call(first, http.MethodPost, "/api/auth/tokens", map[string]any{"name": "project access", "expiresInDays": 1}, cookie, http.StatusCreated)
		var issued issuedToken
		if json.Unmarshal(response.Body.Bytes(), &issued) != nil || !strings.HasPrefix(issued.Token, "afp_") || issued.Metadata.UserID != userID {
			t.Fatal("token issuance did not return the expected public metadata")
		}
		return issued, response.Body.String()
	}
	adminID, adminCookie := register("Fixture-Admin", true)
	ownerID, ownerCookie := register("Fixture-Owner", false)
	memberID, memberCookie := register("Fixture-Member", false)
	viewerID, viewerCookie := register("Fixture-Viewer", false)
	wrong := map[string]string{"login": "FIXTURE-MEMBER", "password": "fixture-wrong-password"}
	call(second, http.MethodPost, "/api/auth/password", wrong, nil, http.StatusUnauthorized)
	login := call(second, http.MethodPost, "/api/auth/password", map[string]string{"login": "FIXTURE-MEMBER", "password": password}, nil, http.StatusOK)
	if cookies := login.Result().Cookies(); len(cookies) != 1 || !cookies[0].HttpOnly {
		t.Fatal("password login on the second API connection did not issue a secure session")
	}
	const projectID, projectPath = "scylla-team", "/api/projects/scylla-team"
	project := domain.Project{ID: projectID, Name: "Scylla team", OwnerID: ownerID, Members: []domain.ProjectMember{
		{UserID: memberID, Role: domain.ProjectRoleMember}, {UserID: viewerID, Role: domain.ProjectRoleViewer},
	}}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	for _, actor := range []map[string]string{adminCookie, ownerCookie, memberCookie, viewerCookie} {
		call(second, http.MethodGet, projectPath, nil, actor, http.StatusNoContent)
	}
	adminToken, _ := issueToken(adminCookie, adminID)
	adminBearer := map[string]string{"Authorization": "Bearer " + adminToken.Token}
	call(second, http.MethodPut, projectPath, nil, adminBearer, http.StatusNoContent)
	call(second, http.MethodPut, projectPath, nil, memberCookie, http.StatusNoContent)
	call(second, http.MethodPut, projectPath, nil, viewerCookie, http.StatusForbidden)
	if err := accounts.SetUserPlatformRole(adminID, ""); err != nil {
		t.Fatal(err)
	}
	current := call(second, http.MethodGet, "/api/auth/current", nil, adminCookie, http.StatusOK)
	var session struct{ User auth.User }
	if json.Unmarshal(current.Body.Bytes(), &session) != nil || session.User.ID != adminID || session.User.IsPlatformAdmin {
		t.Fatal("a signed session retained the old platform administrator role")
	}
	call(second, http.MethodGet, projectPath, nil, adminCookie, http.StatusForbidden)
	call(second, http.MethodGet, projectPath, nil, adminBearer, http.StatusForbidden)
	wrongID, err := auth.SignUser(&auth.User{ID: memberID, LoginName: "Fixture-Owner", AuthTime: time.Now().UTC()}, secret)
	if err != nil {
		t.Fatal(err)
	}
	call(second, http.MethodGet, projectPath, nil, map[string]string{"Cookie": authCookieName + "=" + wrongID}, http.StatusUnauthorized)

	issued, issueBody := issueToken(memberCookie, memberID)
	digest := sha256.Sum256([]byte(issued.Token))
	digestHex := hex.EncodeToString(digest[:])
	listed := call(second, http.MethodGet, "/api/auth/tokens", nil, memberCookie, http.StatusOK)
	if strings.Contains(issueBody, digestHex) || strings.Contains(listed.Body.String(), digestHex) ||
		strings.Contains(listed.Body.String(), issued.Token) || !strings.Contains(listed.Body.String(), issued.Metadata.ID) {
		t.Fatal("token listing disclosed authentication material or lost the issued token")
	}
	bearer := map[string]string{"Authorization": "Bearer " + issued.Token}
	call(second, http.MethodPut, projectPath, nil, bearer, http.StatusNoContent)
	call(second, http.MethodPost, "/api/auth/tokens", map[string]string{"name": "derived"}, bearer, http.StatusUnauthorized)
	visible := call(second, http.MethodGet, "/api/projects", nil, bearer, http.StatusOK)
	var visibleProjects map[string]bool
	if json.Unmarshal(visible.Body.Bytes(), &visibleProjects) != nil || !visibleProjects[projectID] {
		t.Fatal("the cross-connection membership projection did not include the original project grant")
	}
	project, found := projects.Project(projectID)
	if !found {
		t.Fatal("the project vanished before membership revocation")
	}
	project.Members = []domain.ProjectMember{{UserID: viewerID, Role: domain.ProjectRoleViewer}}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	call(second, http.MethodGet, projectPath, nil, bearer, http.StatusForbidden)
	visible = call(second, http.MethodGet, "/api/projects", nil, bearer, http.StatusOK)
	visibleProjects = nil
	if json.Unmarshal(visible.Body.Bytes(), &visibleProjects) != nil || visibleProjects[projectID] {
		t.Fatal("a stale membership candidate authorized a removed member")
	}
	path := "/api/auth/tokens/" + issued.Metadata.ID
	call(first, http.MethodDelete, path, nil, ownerCookie, http.StatusNotFound)
	call(first, http.MethodDelete, path, nil, memberCookie, http.StatusOK)
	call(second, http.MethodGet, projectPath, nil, bearer, http.StatusUnauthorized)
	call(second, http.MethodDelete, path, nil, memberCookie, http.StatusNotFound)
}

const scyllaHTTPFixtureTimeout = 55 * time.Second

func newScyllaHTTPFixture(t *testing.T) (context.Context, *gocql.Session, *gocql.Session, string) {
	t.Helper()
	return newScyllaHTTPFixtureWithin(t, scyllaHTTPFixtureTimeout)
}

func newScyllaHTTPFixtureWithin(t *testing.T, timeout time.Duration) (context.Context, *gocql.Session, *gocql.Session, string) {
	t.Helper()
	return newScyllaHTTPFixtureWithDeadlines(t, timeout, 6*time.Second)
}

func newScyllaHTTPFixtureWithDeadlines(t *testing.T, timeout, cleanupTimeout time.Duration) (context.Context, *gocql.Session, *gocql.Session, string) {
	t.Helper()
	host := os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_HOST")
	if host == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_SCYLLADB_HOST to a local ScyllaDB fixture")
	}
	ip, ipErr := netip.ParseAddr(host)
	port, portErr := strconv.Atoi(os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_PORT"))
	dc := os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_DATACENTER")
	if ipErr != nil || !ip.Unmap().IsLoopback() || ip.Zone() != "" || portErr != nil || port < 1 || port > 65535 ||
		!regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`).MatchString(dc) {
		t.Fatal("ScyllaDB HTTP fixture requires an explicit loopback endpoint and a valid data center")
	}
	keyspace := "mantis_exec_http_" + strings.ToLower(rand.Text())
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	t.Cleanup(cancel)
	cluster := gocql.NewCluster(host)
	cluster.Port, cluster.ProtoVersion = port, 4
	cluster.DisableShardAwarePort = true
	cluster.ConnectTimeout = 5 * time.Second
	cluster.Timeout = max(cluster.Timeout, cleanupTimeout)
	cluster.Consistency, cluster.SerialConsistency = gocql.LocalQuorum, gocql.LocalSerial
	cluster.HostFilter = gocql.HostFilterFunc(func(info *gocql.HostInfo) bool { return info.ConnectAddress().IsLoopback() })
	admin, err := cluster.CreateSession()
	if err != nil {
		t.Fatal("connect to dedicated ScyllaDB HTTP fixture")
	}
	t.Cleanup(admin.Close)
	ddl := fmt.Sprintf(`CREATE KEYSPACE "%s" WITH replication = {'class':'NetworkTopologyStrategy','%s':1}
		AND durable_writes = true AND tablets = {'enabled':false}`, keyspace, dc)
	if err := admin.QueryWithContext(ctx, ddl).DefaultTimestamp(false).Exec(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), cleanupTimeout)
		defer stop()
		if err := admin.QueryWithContext(cleanup, `DROP KEYSPACE "`+keyspace+`"`).DefaultTimestamp(false).Exec(); err != nil {
			t.Errorf("remove dedicated ScyllaDB HTTP fixture: %v", err)
		}
	})
	if _, err := scylladb.ApplyCatalog(ctx, admin, keyspace, true); err != nil {
		t.Fatal(err)
	}
	open := func() *gocql.Session {
		t.Helper()
		session, err := scylladb.OpenConnection(ctx, scylladb.ConnectionConfig{Hosts: []string{host}, Port: port, DataCenter: dc,
			Keyspace: keyspace, Development: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(session.Close)
		return session
	}
	return ctx, open(), open(), keyspace
}
