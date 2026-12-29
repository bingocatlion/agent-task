// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/gitegress"
	"agentflow/internal/gitwork"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"

	"github.com/gin-gonic/gin"
)

func TestPersonalGitCredentialsUseSelectedStorage(t *testing.T) {
	testPersonalGitCredentialsUseSelectedStorage(t, cvAStore(t))
}

func TestMySQLPersonalGitCredentialsUseSelectedStorage(t *testing.T) {
	t.Setenv("AGENTFLOW_TEST_MYSQL_DSN", os.Getenv("MANTIS_TEST_MYSQL_PERSONAL_GIT_DSN"))
	testPersonalGitCredentialsUseSelectedStorage(t, openSelectedMySQLFixture(t))
}

func TestPostgresPersonalGitCredentialsUseSelectedStorage(t *testing.T) {
	t.Setenv("MANTIS_EXECUTION_TEST_POSTGRES_CATALOG_DSN", os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_PERSONAL_GIT_DSN"))
	testPersonalGitCredentialsUseSelectedStorage(t, openSelectedPostgresFixture(t))
}

func testPersonalGitCredentialsUseSelectedStorage(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "selected-git-account-test-session")
	t.Setenv("AGENTFLOW_GITHUB_CLIENT_ID", "fixture-client")
	t.Setenv("AGENTFLOW_GONGFENG_HOST", "git.selected.example")
	t.Setenv("AGENTFLOW_PREVIEW_LOCAL_LOGIN", "")
	t.Setenv("AGENTFLOW_LOCAL_LOGIN_USER", "")

	const (
		host         = "github.com"
		primaryToken = "fixture-primary-github"
		manualToken  = "fixture-selected-manual"
		deviceToken  = "fixture-selected-device"
		managedToken = "fixture-selected-gongfeng"
	)
	user := domain.User{ID: 4806, LoginName: "selected-git-user", CodexAPIKey: "fixture-retained-model-key"}
	primary := cvAStore(t)
	if err := primary.PutUser(domain.User{ID: user.ID, LoginName: "primary-git-user"}); err != nil {
		t.Fatal(err)
	}
	if err := selected.PutUser(user); err != nil {
		t.Fatal(err)
	}
	primaryCredential := domain.GitHTTPCredentialSecret{
		GitHTTPCredential: domain.GitHTTPCredential{Name: "Primary account", Platform: domain.GitPlatformGitHub, Host: host,
			Username: domain.GitTokenHTTPUser}, Token: primaryToken,
	}
	if err := primary.SaveGitHTTPCredential(user.ID, "", primaryCredential); err != nil {
		t.Fatal(err)
	}
	primaryCredential.Host = "primary-only.example.test"
	primaryCredential.Platform = domain.GitPlatformGitLab
	if err := primary.SaveGitHTTPCredential(user.ID, "", primaryCredential); err != nil {
		t.Fatal(err)
	}
	router, background := NewWithNotificationsAndBackground(t.Context(), primary,
		engine.New(primary, runtime.NewManager(t.TempDir())), tracker.NewService(), "", "", notification.New(primary),
		BackgroundOptions{ExecutionStorage: ExecutionHTTPStorage{Accounts: selected.UsersRepo}})
	t.Cleanup(background.Stop)

	t.Run("manual personal settings and workspace use the selected account", func(t *testing.T) {
		const route = "/api/users/4806/git-http-credentials"
		before := requestJSONAuthed[[]domain.GitHTTPCredential](t, router, user, http.MethodGet, route, nil, http.StatusOK)
		if len(before) != 0 {
			t.Fatal("the selected account received credentials from the primary database")
		}
		saved := requestJSONAuthed[[]domain.GitHTTPCredential](t, router, user, http.MethodPut, route,
			gitHTTPCredentialInput{Name: "Selected account", Platform: domain.GitPlatformGitHub, Host: host, Token: manualToken}, http.StatusOK)
		if len(saved) != 1 || saved[0].Name != "Selected account" {
			t.Fatal("the selected personal credential was not returned")
		}
		d := deps{repo: primary, accountStore: selected.UsersRepo}
		workspace, ok := d.workspaceGitHTTPCredential(t.Context(), user.ID, host)
		if !ok || workspace.Token != manualToken || d.assistantGitHubMCPToken(t.Context(), user.ID) != manualToken {
			t.Fatal("the workspace or MCP read from a different credential source")
		}
		if runtimeCredentials := d.executionGitHTTPCredentials(t.Context(), user.ID); len(runtimeCredentials) != 1 ||
			runtimeCredentials[host].Token != manualToken {
			t.Fatal("the execution credential set did not use the selected account")
		}
		if hosts := d.workspaceGitHTTPHosts(t.Context(), user.ID); len(hosts) != 1 || hosts[host] != domain.GitPlatformGitHub {
			t.Fatal("the workspace advertised a host outside the selected account")
		}
		gateway := &agentToolGateway{deps: &d}
		session := &AgentToolSession{UserID: user.ID, User: user, RuntimeMode: domain.AssistantModeWorkspace}
		payload := json.RawMessage(`{"protocol":"https","host":"github.com","caller":"git"}`)
		if current := gateway.gitCredential(t.Context(), session, payload); current.Password != manualToken {
			t.Fatal("the selected session could not fetch its credential from the relay")
		}
		session.User.LoginName = "primary-git-user"
		if stale := gateway.gitCredential(t.Context(), session, payload); stale != (gitCredentialResult{}) {
			t.Fatal("the relay accepted a session belonging to another account")
		}
		requestJSONAuthed[[]domain.GitHTTPCredential](t, router, user, http.MethodDelete, route+"/"+saved[0].ID, nil, http.StatusOK)
		if _, ok := d.workspaceGitHTTPCredential(t.Context(), user.ID, host); ok {
			t.Fatal("the revoked selected credential resolved from a fallback")
		}
		if hosts := d.workspaceGitHTTPHosts(t.Context(), user.ID); len(hosts) != 0 {
			t.Fatal("the workspace kept an advertised host after its credential was removed")
		}
		if credential, ok := primary.GitHTTPCredentialForHost(t.Context(), user.ID, host); !ok || credential.Token != primaryToken {
			t.Fatal("personal credential commands modified the primary database")
		}
	})

	t.Run("GitHub device authorization and repository list", func(t *testing.T) {
		h := newGitHubHandlers(&deps{repo: primary, accountStore: selected.UsersRepo, authClient: auth.NewClientFromEnv()})
		h.client.Transport = githubTestTransport(func(req *http.Request) (*http.Response, error) {
			switch req.URL.Path {
			case "/login/device/code":
				return githubTestResponse(`{"device_code":"fixture-device-code","user_code":"ABCD-EFGH","verification_uri":"https://github.com/login/device","expires_in":900,"interval":5}`), nil
			case "/login/oauth/access_token":
				return githubTestResponse(`{"access_token":"` + deviceToken + `"}`), nil
			case "/user", "/user/repos":
				if req.Header.Get("Authorization") != "Bearer "+deviceToken {
					t.Error("the GitHub provider received a credential from a different database")
					return githubTestResponse(`{}`), nil
				}
				if req.URL.Path == "/user" {
					return githubTestResponse(`{"login":"fixture-provider-account"}`), nil
				}
				return githubTestResponse(`[{"full_name":"fixture/selected-repository"}]`), nil
			default:
				t.Fatalf("unexpected GitHub endpoint %s", req.URL.Path)
				return nil, nil
			}
		})
		g := gin.New()
		g.POST("/api/auth/github/device", h.start)
		g.POST("/api/auth/github/poll", h.poll)
		g.GET("/api/auth/github/repositories", h.repositories)
		flow := requestJSONAuthed[map[string]any](t, g, user, http.MethodPost, "/api/auth/github/device", nil, http.StatusOK)
		h.grants[user.ID].next = time.Now().Add(-time.Second)
		result := requestJSONAuthed[map[string]any](t, g, user, http.MethodPost, "/api/auth/github/poll",
			map[string]any{"flowId": flow["flowId"]}, http.StatusOK)
		raw, err := json.Marshal(result)
		if err != nil || strings.Contains(string(raw), deviceToken) || result["status"] != "connected" {
			t.Fatal("the device response failed to return a public connection result")
		}
		repositories := requestJSONAuthed[map[string]any](t, g, user, http.MethodGet, "/api/auth/github/repositories", nil, http.StatusOK)
		list, ok := repositories["repositories"].([]any)
		if !ok || len(list) != 1 {
			t.Fatal("the GitHub repository list could not use the selected grant")
		}
		credential, found := selected.GitHTTPCredentialForHost(t.Context(), user.ID, host)
		unchanged, primaryFound := primary.GitHTTPCredentialForHost(t.Context(), user.ID, host)
		if !found || !primaryFound || credential.Token != deviceToken || unchanged.Token != primaryToken {
			t.Fatal("the device grant was written to the wrong credential store")
		}
	})

	t.Run("Gongfeng authorization uses the selected account", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/token":
				_, _ = w.Write([]byte(`{"access_token":"` + managedToken + `","refresh_token":"fixture-selected-refresh","expires_in":7200}`))
			case "/api/v3/user":
				if r.Header.Get("Authorization") != "Bearer "+managedToken {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				_, _ = w.Write([]byte(`{"username":"selected-git-user"}`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		t.Cleanup(server.Close)
		t.Setenv("AGENTFLOW_GONGFENG_OAUTH_CLIENT_ID", "fixture-app")
		t.Setenv("AGENTFLOW_GONGFENG_OAUTH_CLIENT_SECRET", "fixture-secret")
		t.Setenv("AGENTFLOW_GONGFENG_OAUTH_REDIRECT_URI", "http://localhost/api/auth/gongfeng/callback")
		t.Setenv("AGENTFLOW_GONGFENG_OAUTH_TOKEN_URL", server.URL+"/token")
		t.Setenv("AGENTFLOW_GONGFENG_OAUTH_API_BASE", server.URL+"/api/v3")
		t.Setenv("AGENTFLOW_GONGFENG_OAUTH_AUTHORIZE_URL", server.URL+"/authorize")

		req := httptest.NewRequest(http.MethodGet, "/api/auth/gongfeng/start", nil)
		signed, err := auth.NewClientFromEnv().SignUser(&auth.User{ID: user.ID, LoginName: user.LoginName, AuthTime: time.Now().UTC()})
		if err != nil {
			t.Fatal(err)
		}
		req.AddCookie(&http.Cookie{Name: authCookieName, Value: signed})
		start := httptest.NewRecorder()
		router.ServeHTTP(start, req)
		redirect, err := url.Parse(start.Header().Get("Location"))
		if start.Code != http.StatusFound || err != nil || redirect.Query().Get("state") == "" {
			t.Fatalf("Gongfeng start returned HTTP %d", start.Code)
		}
		callback := httptest.NewRecorder()
		router.ServeHTTP(callback, httptest.NewRequest(http.MethodGet,
			"/api/auth/gongfeng/callback?code=fixture-code&state="+url.QueryEscape(redirect.Query().Get("state")), nil))
		if callback.Code != http.StatusFound {
			t.Fatalf("Gongfeng callback returned HTTP %d", callback.Code)
		}
		saved, selectedFound := selected.User(user.ID)
		legacy, primaryFound := primary.User(user.ID)
		if !selectedFound || !primaryFound || saved.GitToken != managedToken || saved.GongfengRefreshToken != "fixture-selected-refresh" ||
			saved.CodexAPIKey != "fixture-retained-model-key" || legacy.GitToken != "" {
			t.Fatal("the managed grant reached the wrong account or replaced unrelated settings")
		}
	})

	t.Run("SSH keys use the selected account for settings and execution", func(t *testing.T) {
		const route = "/api/users/4806/git-ssh-keys"
		const remote = "ssh://git@git-ssh.example.test:2222/team/source.git"
		remoteHost, err := gitwork.SSHHostScope(remote)
		if err != nil {
			t.Fatal(err)
		}
		primaryKey, _ := sshTestIdentity(t)
		selectedKey, _ := sshTestIdentity(t)
		if err := primary.SaveGitSSHKey(user.ID, "", remoteHost, "Primary SSH key", primaryKey); err != nil {
			t.Fatal(err)
		}
		if listed := requestJSONAuthed[[]domain.GitSSHKey](t, router, user, http.MethodGet, route, nil, http.StatusOK); len(listed) != 0 {
			t.Fatal("the selected account received a primary SSH key description")
		}
		saved := requestJSONAuthed[[]map[string]string](t, router, user, http.MethodPut, route,
			map[string]string{"host": remote, "name": "Selected SSH key", "privateKey": selectedKey}, http.StatusOK)
		if len(saved) != 1 || saved[0]["name"] != "Selected SSH key" || saved[0]["host"] != remoteHost || len(saved[0]) != 3 {
			t.Fatal("the response did not contain only the selected SSH key description")
		}
		d := deps{repo: primary, accountStore: selected.UsersRepo}
		selectedMaterial, err := gitwork.NormalizeSSHPrivateKey(selectedKey)
		if err != nil {
			t.Fatal(err)
		}
		if d.workspaceGitSSHHosts(user.ID)[remoteHost] != selectedMaterial ||
			d.executionGitSSHKeys(user.ID, []string{remote})[remote] != selectedMaterial {
			t.Fatal("workspace or execution received SSH key material outside the selected account")
		}
		requestJSONAuthed[[]domain.GitSSHKey](t, router, user, http.MethodDelete, route+"/"+saved[0]["id"], nil, http.StatusOK)
		if d.executionGitSSHKeys(user.ID, []string{remote})[remote] != "" ||
			primary.GitSSHKeysForRemotes(user.ID, []string{remote})[remote] != primaryKey {
			t.Fatal("removing the selected key touched or reused the primary key")
		}
	})

	t.Run("workflow commit identity uses the selected HTTPS host authority", func(t *testing.T) {
		const authority = "selected-commit-identity.example.test"
		addresses := []netip.Addr{netip.MustParseAddr("192.0.2.21"), netip.MustParseAddr("192.0.2.22")}
		for i, store := range []*repo.Store{primary, selected} {
			if err := store.CreatePlatformGitHTTPSHost(t.Context(), &repo.PlatformGitHTTPSHost{
				Host: authority, Platform: domain.GitPlatformGitLab, Addresses: addresses[i : i+1],
			}); err != nil {
				t.Fatal(err)
			}
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/user" || r.Header.Get("PRIVATE-TOKEN") != manualToken {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"username":"selected","name":"Selected Identity","commit_email":"selected@example.test"}`))
		}))
		t.Cleanup(server.Close)
		priorBase, priorClient := gitHostAPIBase, gitHostClient
		t.Cleanup(func() { gitHostAPIBase, gitHostClient = priorBase, priorClient })
		gitHostAPIBase = func(domain.GitHTTPCredential) string { return server.URL }
		gitHostClient = func(lookup gitegress.HTTPSHostLookup) *http.Client {
			approved, err := lookup(t.Context(), authority)
			if err != nil || !slices.Equal(approved, addresses[1:]) {
				t.Fatalf("workflow commit identity used the wrong host authority: %v (%v)", approved, err)
			}
			return server.Client()
		}
		execution := engine.New(primary, runtime.NewManager(t.TempDir()))
		_, bg := NewWithNotificationsAndBackground(t.Context(), primary, execution, nil, "", "", notification.New(primary), BackgroundOptions{
			ExecutionStorage: ExecutionHTTPStorage{Accounts: selected.UsersRepo, GitHTTPS: selectedCommitIdentityHosts{store: selected}},
		})
		t.Cleanup(bg.Stop)
		name, email := execution.ResolveGitCommitIdentity(t.Context(), user.ID, domain.GitHTTPCredentialSecret{
			GitHTTPCredential: domain.GitHTTPCredential{Host: authority, Platform: domain.GitPlatformGitLab}, Token: manualToken,
		})
		if name != "Selected Identity" || email != "selected@example.test" {
			t.Fatalf("workflow commit identity = %q <%s>", name, email)
		}
	})

	t.Run("an account-only store does not fall back to primary credentials", func(t *testing.T) {
		d := deps{repo: primary, accountStore: struct{ accountstore.Store }{selected.UsersRepo}}
		if d.personalGitHTTPStorage() != nil {
			t.Fatal("a credential-less account adapter fell back to the application store")
		}
		if _, found := d.personalGitHTTPCredentialForHost(context.Background(), user.ID, host); found {
			t.Fatal("an account-only adapter returned the primary credential")
		}
		if len(d.workspaceGitHTTPHosts(t.Context(), user.ID)) != 0 {
			t.Fatal("an account-only adapter advertised primary credential hosts")
		}
		if len(d.workspaceGitSSHHosts(user.ID)) != 0 {
			t.Fatal("an account-only adapter returned primary SSH keys")
		}
	})
}

type selectedCommitIdentityHosts struct {
	gitcredentialstore.Store
	store *repo.Store
}

func (h selectedCommitIdentityHosts) PlatformGitHTTPSAddresses(ctx context.Context, target string) ([]netip.Addr, error) {
	return h.store.PlatformGitHTTPSAddresses(ctx, target)
}
