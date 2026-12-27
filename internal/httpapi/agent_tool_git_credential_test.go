package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/gitegress"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestGatewayGitCredentialServesOnlyTheSpeakersConfiguredHost(t *testing.T) {
	f := cvBNewHTTPFixture(t)
	save := func(userID int64, host, platform, token string, expose bool) {
		t.Helper()
		err := f.s.SaveGitHTTPCredential(userID, "", domain.GitHTTPCredentialSecret{
			GitHTTPCredential: domain.GitHTTPCredential{Name: host, Platform: platform, Host: host},
			Token:             token,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	save(f.user.ID, "github.com", domain.GitPlatformGitHub, "speaker-github", true)
	save(f.user.ID, "gitlab.example.org:8443", domain.GitPlatformGitLab, "speaker-gitlab", true)
	save(f.user.ID, "hidden.example.org", domain.GitPlatformOther, "speaker-hidden", false)
	save(f.user.ID+1, "ghe.example.com", domain.GitPlatformGitHub, "other-user", true)

	gateway := &agentToolGateway{deps: &deps{repo: f.s}}
	s := &AgentToolSession{Token: "git-session", UserID: f.user.ID, RuntimeMode: domain.AssistantModeWorkspace, ChatSessionID: "chat"}
	ask := func(session *AgentToolSession, params map[string]string) gitCredentialResult {
		t.Helper()
		raw, _ := json.Marshal(params)
		response := gateway.handleRPC(withAgentToolToken(context.Background(), session.Token), session, agentToolRPCRequest{
			JSONRPC: "2.0", ID: json.RawMessage(`1`), Method: agentGitCredentialMethod, Params: raw,
		})
		if response == nil {
			t.Fatal("gitCredential RPC returned no response")
		}
		if response.Error != nil {
			return gitCredentialResult{}
		}
		result, ok := response.Result.(gitCredentialResult)
		if !ok {
			t.Fatalf("unexpected result %T", response.Result)
		}
		return result
	}

	got := ask(s, map[string]string{"protocol": "https", "host": "github.com", "caller": "git"})
	if got.Username != domain.GitTokenHTTPUser || got.Password != "speaker-github" || got.Platform != domain.GitPlatformGitHub {
		t.Fatalf("github.com credential = %+v", got)
	}
	if got := ask(s, map[string]string{"protocol": "https", "host": "gitlab.example.org:8443"}); got.Password != "speaker-gitlab" {
		t.Fatalf("host with port = %+v", got)
	}
	if got := ask(s, map[string]string{"protocol": "https", "host": "hidden.example.org"}); got.Password != "speaker-hidden" {
		t.Fatal("all configured hosts must be available")
	}
	for name, params := range map[string]map[string]string{
		"plain http":          {"protocol": "http", "host": "github.com"},
		"different port":      {"protocol": "https", "host": "gitlab.example.org"},
		"another user's host": {"protocol": "https", "host": "ghe.example.com"},
		"unconfigured":        {"protocol": "https", "host": "evil.example.net"},
		"injected attributes": {"protocol": "https", "host": "github.com\nhost=evil.example.net"},
	} {
		if got := ask(s, params); got != (gitCredentialResult{}) {
			t.Errorf("%s must get no credential, got %+v", name, got)
		}
	}
	hosts := s.requestedGitHosts()
	if len(hosts) != 3 || hosts["github.com"] != domain.GitPlatformGitHub || hosts["gitlab.example.org:8443"] != domain.GitPlatformGitLab {
		t.Fatalf("requested hosts = %v", hosts)
	}
	basic := base64.StdEncoding.EncodeToString([]byte(domain.GitTokenHTTPUser + ":speaker-github"))
	leaked := "token speaker-github, url https://x:speaker-gitlab@h, Authorization: Basic " + basic + " other-user"
	for _, text := range []string{redactAssistantSecrets(leaked, domain.User{}), sanitizeAssistantDiagnostic(leaked, domain.User{}, 4096)} {
		if strings.Contains(text, "speaker-") || strings.Contains(text, strings.TrimRight(basic, "=")) || !strings.Contains(text, "other-user") {
			t.Fatalf("issued tokens must be redacted from any output, only those: %s", text)
		}
	}

	platform := &AgentToolSession{Token: "platform-session", UserID: f.user.ID, RuntimeMode: domain.AssistantModePlatform}
	if got := ask(platform, map[string]string{"protocol": "https", "host": "github.com"}); got != (gitCredentialResult{}) {
		t.Fatal("a platform-mode turn must not receive Git tokens")
	}
	closed := &AgentToolSession{Token: "closed-session", UserID: f.user.ID, RuntimeMode: domain.AssistantModeWorkspace}
	closed.closed.Store(true)
	if got := ask(closed, map[string]string{"protocol": "https", "host": "github.com"}); got != (gitCredentialResult{}) {
		t.Fatal("a finished turn must not receive Git tokens")
	}
}

// The workspace command carries the exposed hosts and the session gateway,
// never a token; a runner too old for the helper gets neither.
func TestBindWorkspaceGitCarriesHostsNotTokens(t *testing.T) {
	prevClient := gitHostClient
	gitHostClient = func(gitegress.HTTPSHostLookup) *http.Client {
		return &http.Client{Transport: githubTestTransport(func(*http.Request) (*http.Response, error) {
			return nil, fmt.Errorf("offline test transport")
		})}
	}
	defer func() { gitHostClient = prevClient }()

	f := cvBNewHTTPFixture(t)
	err := f.s.SaveGitHTTPCredential(f.user.ID, "", domain.GitHTTPCredentialSecret{
		GitHTTPCredential: domain.GitHTTPCredential{Name: "GitHub", Platform: domain.GitPlatformGitHub, Host: "github.com"},
		Token:             "speaker-github",
	})
	if err != nil {
		t.Fatal(err)
	}
	const plainHost = "git.example.org:8080"
	if err := f.s.CreatePlatformGitHTTPHost(t.Context(), &repo.PlatformGitHTTPHost{Host: plainHost}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.SaveGitHTTPCredential(f.user.ID, "", domain.GitHTTPCredentialSecret{
		GitHTTPCredential: domain.GitHTTPCredential{Name: "Internal Git", Host: "http://" + plainHost},
		Token:             "speaker-http",
	}); err != nil {
		t.Fatal(err)
	}
	for _, r := range []domain.Runner{{ID: "old", RunnerVersion: "0.10.1"}, {ID: "base", RunnerVersion: "0.11.2"}, {ID: "new", RunnerVersion: domain.RunnerVersionGitPlainHTTP}} {
		if err := f.s.PutRunner(r); err != nil {
			t.Fatal(err)
		}
	}
	h := &assistantHandlers{deps: &deps{repo: f.s}}
	for _, tc := range []struct {
		runner       string
		https, plain bool
	}{{"", true, true}, {"new", true, true}, {"base", true, false}, {"old", false, false}} {
		s := &AgentToolSession{Token: "bind-" + tc.runner, UserID: f.user.ID, User: f.user, ExecutionRunnerID: tc.runner}
		command, credentials := h.bindWorkspaceGit(context.Background(), s, runtime.CommandSpec{}, runtime.RunCredentials{GitHTTPCredentials: map[string]domain.GitHTTPExecutionCredential{"github.com": {Token: "must-not-travel-with-main-bot-command"}}})
		env := runtime.CommandEnvironment(command)
		if credentials.GitHTTPCredentials != nil || !slices.Contains(command.CredentialBindings, runtime.BindGitWorkspace) {
			t.Fatalf("runner %q: credentials %v, bindings %v", tc.runner, credentials.GitHTTPCredentials, command.CredentialBindings)
		}
		if got := credentials.GitHTTPHosts["github.com"] == domain.GitPlatformGitHub && env[runtime.SessionGatewayEnv] == agentToolMCPURL(s.Token); got != tc.https {
			t.Fatalf("runner %q: hosts %v, gateway %q", tc.runner, credentials.GitHTTPHosts, env[runtime.SessionGatewayEnv])
		}
		if got := credentials.GitHTTPHosts["http://"+plainHost] == domain.GitPlatformOther; got != tc.plain {
			t.Fatalf("runner %q: unexpected HTTP authorization in %v", tc.runner, credentials.GitHTTPHosts)
		}
		for key, value := range env {
			if strings.Contains(value, "speaker-github") || strings.Contains(value, "speaker-http") {
				t.Fatalf("runner %q: %s carries the token", tc.runner, key)
			}
		}
	}
}

func TestWorkspaceGitUsesSelectedCredentialsAndRepository(t *testing.T) {
	gitCommitIdentityCache.reset()
	t.Cleanup(gitCommitIdentityCache.reset)
	h, user := workbenchFixture(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const (
		selectedHost = "selected-git.example.test"
		legacyHost   = "legacy-git.example.test"
		runnerID     = "workspace-git-runner"
		selectedKey  = "fixture-selected-git-credential"
	)
	for _, host := range []string{selectedHost, legacyHost} {
		must(h.repo.SaveGitHTTPCredential(user.ID, "", domain.GitHTTPCredentialSecret{
			GitHTTPCredential: domain.GitHTTPCredential{Name: host, Platform: domain.GitPlatformGitLab, Host: host},
			Token:             "fixture-primary-only-credential",
		}))
	}
	must(h.repo.PutProject(domain.Project{ID: "workbench", Name: "Primary project", OwnerID: user.ID, DefaultRepositoryID: "primary-repository"}))
	must(h.repo.PutRepository(domain.Repository{
		ID: "primary-repository", ProjectID: "workbench", Name: "Primary repo", CloneURL: "https://" + legacyHost + "/team/source.git",
	}))
	must(h.repo.PutRunner(domain.Runner{ID: runnerID, RunnerVersion: "0.10.1"}))
	must(selected.PutUser(domain.User{ID: user.ID, LoginName: user.LoginName}))
	must(selected.PutProject(domain.Project{ID: "workbench", Name: "Selected project", OwnerID: user.ID, DefaultRepositoryID: "selected-repository"}))
	must(selected.PutRepository(domain.Repository{
		ID: "selected-repository", ProjectID: "workbench", Name: "Selected repo", CloneURL: "https://" + selectedHost + "/team/source.git",
	}))
	must(selected.PutRunner(domain.Runner{ID: runnerID, RunnerVersion: domain.RunnerVersionGitPlainHTTP}))
	credential := domain.GitHTTPExecutionCredential{
		GitHTTPCredential: domain.GitHTTPCredential{Name: "Selected GitLab", Platform: domain.GitPlatformGitLab, Host: selectedHost},
		Token:             selectedKey,
	}
	fixture := &workspaceGitHTTPSFixture{
		owner:      user.ID,
		credential: credential,
		github:     domain.GitHTTPCredential{Name: "Other selected endpoint", Platform: domain.GitPlatformGitHub, Host: "github.com"},
		address:    netip.MustParseAddr("192.0.2.41"),
	}
	ExecutionHTTPStorage{Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo,
		Repositories: selected.CatalogRepo, GitHTTPS: fixture}.configure(h.deps)
	h.runnerStore = selected.RunnersRepo
	previousHostClient := gitHostClient
	t.Cleanup(func() { gitHostClient = previousHostClient })
	gitHostClient = func(lookup gitegress.HTTPSHostLookup) *http.Client {
		return &http.Client{Transport: githubTestTransport(func(request *http.Request) (*http.Response, error) {
			addresses, err := lookup(request.Context(), selectedHost)
			if err != nil || !slices.Equal(addresses, []netip.Addr{fixture.address}) {
				t.Error("commit identity did not use the selected host authorization")
			}
			if request.URL.Host != selectedHost || request.Header.Get("PRIVATE-TOKEN") != selectedKey {
				t.Error("commit identity used an unexpected host or credential")
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(
				`{"username":"selected-user","name":"Selected User","commit_email":"selected@example.test"}`))}, nil
		})}
	}
	session := &AgentToolSession{Token: "workspace-selected-token", User: user, UserID: user.ID,
		ProjectID: "workbench", RuntimeMode: domain.AssistantModeWorkspace, ExecutionRunnerID: runnerID}
	command, credentials := h.bindWorkspaceGit(t.Context(), session, runtime.CommandSpec{}, runtime.RunCredentials{})
	if credentials.GitHTTPHosts[selectedHost] != domain.GitPlatformGitLab || credentials.GitHTTPHosts[legacyHost] != "" ||
		credentials.GitHTTPCredentials != nil || runtime.CommandEnvironment(command)[runtime.SessionGatewayEnv] != agentToolMCPURL(session.Token) {
		t.Fatal("workspace command did not receive exactly the selected host metadata and relay")
	}
	if credentials.GitUserName != "Selected User" || credentials.GitUserEmail != "selected@example.test" ||
		!slices.Equal(fixture.requested, []string{selectedHost}) {
		t.Fatal("commit identity did not prefer the repository selected for the project")
	}
	gateway := &agentToolGateway{deps: h.deps}
	ask := func(host string) gitCredentialResult {
		payload, err := json.Marshal(map[string]string{"protocol": "https", "host": host, "caller": "git"})
		must(err)
		return gateway.gitCredential(t.Context(), session, payload)
	}
	if got := ask(selectedHost); got.Password != selectedKey || got.Platform != domain.GitPlatformGitLab {
		t.Fatal("workspace credential relay did not read the selected credential")
	}
	if got := ask(legacyHost); got != (gitCredentialResult{}) {
		t.Fatal("workspace credential relay fell back to a primary-only credential")
	}
	fixture.credential.ExpiresAt = time.Now().Add(-time.Minute)
	if got := ask(selectedHost); got != (gitCredentialResult{}) {
		t.Fatal("workspace credential relay used an expired credential")
	}
	fixture.credential = credential
	fixture.credential.Host = legacyHost
	if got := ask(selectedHost); got != (gitCredentialResult{}) {
		t.Fatal("workspace credential relay used a credential for a different host")
	}
	fixture.credential = credential
	fixture.err = gitcredentialstore.ErrHostChanged
	if got := ask(selectedHost); got != (gitCredentialResult{}) {
		t.Fatal("workspace credential relay fell back after authorization was revoked")
	}
	fixture.err = nil
	credentials.GitSSHHostKeys = map[string]string{"stale-host.example.test:22": "fixture-stale-ssh-key"}
	session.User.LoginName = "stale-account"
	if got := ask(selectedHost); got != (gitCredentialResult{}) {
		t.Fatal("workspace credential relay used the selected credential for a stale account")
	}
	rejectedCommand, declined := h.bindWorkspaceGit(t.Context(), session, command, credentials)
	if len(declined.GitHTTPHosts) != 0 || len(declined.GitSSHHostKeys) != 0 ||
		declined.GitUserName != "" || declined.GitUserEmail != "" ||
		runtime.CommandEnvironment(rejectedCommand)[runtime.SessionGatewayEnv] != "" {
		t.Fatal("workspace bind kept credentials after account identity changed")
	}
}

type workspaceGitHTTPSFixture struct {
	gitcredentialstore.Store
	owner      int64
	credential domain.GitHTTPExecutionCredential
	github     domain.GitHTTPCredential
	address    netip.Addr
	requested  []string
	err        error
}

func (f *workspaceGitHTTPSFixture) GitHTTPCredentials(_ context.Context, userID int64) ([]domain.GitHTTPCredential, error) {
	if userID != f.owner {
		return nil, gitcredentialstore.ErrCredentialMissing
	}
	return []domain.GitHTTPCredential{f.github, f.credential.GitHTTPCredential}, nil
}

func (f *workspaceGitHTTPSFixture) ResolveGitHTTPSCheckout(_ context.Context, userID int64, hosts []string) (gitcredentialstore.Checkout, error) {
	if userID != f.owner || len(hosts) != 1 {
		return gitcredentialstore.Checkout{}, gitcredentialstore.ErrCredentialMissing
	}
	f.requested = append(f.requested, hosts[0])
	if hosts[0] != "selected-git.example.test" || f.err != nil {
		return gitcredentialstore.Checkout{}, f.err
	}
	return gitcredentialstore.Checkout{Credentials: map[string]domain.GitHTTPExecutionCredential{hosts[0]: f.credential}}, nil
}

func (f *workspaceGitHTTPSFixture) PlatformGitHTTPSAddresses(_ context.Context, _ string) ([]netip.Addr, error) {
	return []netip.Addr{f.address}, nil
}

func TestBindWorkspaceGitResolvesCommitIdentityAndFallsBack(t *testing.T) {
	gitCommitIdentityCache.reset()
	t.Cleanup(gitCommitIdentityCache.reset)

	now := time.Date(2026, 11, 27, 7, 0, 0, 0, time.UTC)
	prevNow := gitCommitIdentityNow
	gitCommitIdentityNow = func() time.Time { return now }
	defer func() { gitCommitIdentityNow = prevNow }()

	glBody := `{"username":"gluser","name":"GL User","commit_email":"gl@example.com"}`
	glCalls := 0
	failCalls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/gitlab/user" && (r.Header.Get("PRIVATE-TOKEN") == "gl-token" || r.Header.Get("PRIVATE-TOKEN") == "gl-token-2"):
			glCalls++
			_, _ = w.Write([]byte(glBody))
		case r.URL.Path == "/github/user" && r.Header.Get("Authorization") == "Bearer gh-token":
			_, _ = w.Write([]byte(`{"id":7,"login":"octo","name":"Octo","email":"octo@example.com"}`))
		case r.URL.Path == "/flaky/user":
			failCalls++
			w.WriteHeader(http.StatusBadGateway)
		default:
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	defer srv.Close()

	prevBase, prevClient := gitHostAPIBase, gitHostClient
	gitHostAPIBase = func(cred domain.GitHTTPCredential) string {
		switch cred.Host {
		case "gitlab.example.com":
			return srv.URL + "/gitlab"
		case "github.com":
			return srv.URL + "/github"
		case "flaky.example.com":
			return srv.URL + "/flaky"
		default:
			return ""
		}
	}
	gitHostClient = func(gitegress.HTTPSHostLookup) *http.Client { return srv.Client() }
	defer func() { gitHostAPIBase, gitHostClient = prevBase, prevClient }()

	f := cvBNewHTTPFixture(t)
	if err := f.s.PutProject(domain.Project{ID: "proj-gl", Name: "GL", DefaultRepositoryID: "repo-gl"}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.PutRepository(domain.Repository{ID: "repo-gl", ProjectID: "proj-gl", Name: "GL App", CloneURL: "https://gitlab.example.com/group/app.git"}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.SaveGitHTTPCredential(f.user.ID, "", domain.GitHTTPCredentialSecret{
		GitHTTPCredential: domain.GitHTTPCredential{Name: "GitHub", Platform: domain.GitPlatformGitHub, Host: "github.com"},
		Token:             "gh-token",
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.SaveGitHTTPCredential(f.user.ID, "", domain.GitHTTPCredentialSecret{
		GitHTTPCredential: domain.GitHTTPCredential{Name: "GitLab", Platform: domain.GitPlatformGitLab, Host: "gitlab.example.com"},
		Token:             "gl-token",
	}); err != nil {
		t.Fatal(err)
	}

	h := &assistantHandlers{deps: &deps{repo: f.s}}
	s := &AgentToolSession{Token: "ws-gl", UserID: f.user.ID, User: f.user, ProjectID: "proj-gl"}
	_, creds := h.bindWorkspaceGit(context.Background(), s, runtime.CommandSpec{}, runtime.RunCredentials{})
	if creds.GitUserName != "GL User" || creds.GitUserEmail != "gl@example.com" || glCalls != 1 {
		t.Fatalf("resolved workspace identity = %q <%s>, glCalls=%d", creds.GitUserName, creds.GitUserEmail, glCalls)
	}

	// Within the 1h TTL, consecutive turns reuse the memory cache without calling /user again.
	glBody = `{"username":"gluser","name":"GL Updated","commit_email":"gl-new@example.com"}`
	_, credsCached := h.bindWorkspaceGit(context.Background(), s, runtime.CommandSpec{}, runtime.RunCredentials{})
	if credsCached.GitUserName != "GL User" || credsCached.GitUserEmail != "gl@example.com" || glCalls != 1 {
		t.Fatalf("cached workspace identity = %q <%s>, glCalls=%d", credsCached.GitUserName, credsCached.GitUserEmail, glCalls)
	}

	// After TTL expires, remote changes take effect without rotating the token.
	now = now.Add(gitCommitIdentityCacheTTL + time.Second)
	_, credsRefreshed := h.bindWorkspaceGit(context.Background(), s, runtime.CommandSpec{}, runtime.RunCredentials{})
	if credsRefreshed.GitUserName != "GL Updated" || credsRefreshed.GitUserEmail != "gl-new@example.com" || glCalls != 2 {
		t.Fatalf("refreshed workspace identity = %q <%s>, glCalls=%d", credsRefreshed.GitUserName, credsRefreshed.GitUserEmail, glCalls)
	}

	// Rotating the token immediately invalidates the cache key.
	credsList, _ := f.s.GitHTTPCredentials(f.user.ID)
	var glID string
	for _, c := range credsList {
		if c.Host == "gitlab.example.com" {
			glID = c.ID
		}
	}
	if err := f.s.SaveGitHTTPCredential(f.user.ID, glID, domain.GitHTTPCredentialSecret{
		GitHTTPCredential: domain.GitHTTPCredential{Name: "GitLab", Platform: domain.GitPlatformGitLab, Host: "gitlab.example.com"},
		Token:             "gl-token-2",
	}); err != nil {
		t.Fatal(err)
	}
	glBody = `{"username":"gluser2","name":"GL Rotated","commit_email":"gl-rotated@example.com"}`
	_, credsRotated := h.bindWorkspaceGit(context.Background(), s, runtime.CommandSpec{}, runtime.RunCredentials{})
	if credsRotated.GitUserName != "GL Rotated" || credsRotated.GitUserEmail != "gl-rotated@example.com" || glCalls != 3 {
		t.Fatalf("rotated-token workspace identity = %q <%s>, glCalls=%d", credsRotated.GitUserName, credsRotated.GitUserEmail, glCalls)
	}

	// Unreachable/erroring hosts use short negative TTL to avoid per-turn timeouts, and retry after expiry.
	if err := f.s.PutUser(domain.User{ID: 902, LoginName: "flaky-user"}); err != nil {
		t.Fatal(err)
	}
	flakyUser, _ := f.s.User(902)
	if err := f.s.SaveGitHTTPCredential(flakyUser.ID, "", domain.GitHTTPCredentialSecret{
		GitHTTPCredential: domain.GitHTTPCredential{Name: "Flaky", Platform: domain.GitPlatformGitHub, Host: "flaky.example.com"},
		Token:             "flaky-tok",
	}); err != nil {
		t.Fatal(err)
	}
	sFlaky := &AgentToolSession{Token: "ws-flaky", UserID: flakyUser.ID, User: flakyUser}
	_, credsFlaky := h.bindWorkspaceGit(context.Background(), sFlaky, runtime.CommandSpec{}, runtime.RunCredentials{})
	if credsFlaky.GitUserEmail != "flaky-user@users.noreply.loopforge.invalid" || failCalls != 1 {
		t.Fatalf("flaky fallback = %q <%s>, failCalls=%d", credsFlaky.GitUserName, credsFlaky.GitUserEmail, failCalls)
	}
	_, _ = h.bindWorkspaceGit(context.Background(), sFlaky, runtime.CommandSpec{}, runtime.RunCredentials{})
	if failCalls != 1 {
		t.Fatalf("negative cache should skip repeat call within TTL, failCalls=%d", failCalls)
	}
	now = now.Add(gitCommitIdentityNegativeCacheTTL + time.Second)
	_, _ = h.bindWorkspaceGit(context.Background(), sFlaky, runtime.CommandSpec{}, runtime.RunCredentials{})
	if failCalls != 2 {
		t.Fatalf("negative cache should retry after expiry, failCalls=%d", failCalls)
	}

	// User without extractable credentials falls back to <login>@users.noreply.loopforge.invalid,
	// while the workspace system prompt documents Tier 2 agent extraction.
	if err := f.s.PutUser(domain.User{ID: 901, LoginName: "plain-user"}); err != nil {
		t.Fatal(err)
	}
	plainUser, _ := f.s.User(901)
	if err := f.s.SaveGitHTTPCredential(plainUser.ID, "", domain.GitHTTPCredentialSecret{
		GitHTTPCredential: domain.GitHTTPCredential{Name: "Other", Platform: domain.GitPlatformOther, Host: "git.custom.example"},
		Token:             "other-tok",
	}); err != nil {
		t.Fatal(err)
	}
	sPlain := &AgentToolSession{Token: "ws-plain", UserID: plainUser.ID, User: plainUser}
	_, credsPlain := h.bindWorkspaceGit(context.Background(), sPlain, runtime.CommandSpec{}, runtime.RunCredentials{})
	if credsPlain.GitUserName != "plain-user" || credsPlain.GitUserEmail != "plain-user@users.noreply.loopforge.invalid" {
		t.Fatalf("tier-3 fallback = %q <%s>", credsPlain.GitUserName, credsPlain.GitUserEmail)
	}
	if !strings.Contains(assistantWorkspaceSystemPrompt, ".loopforge.invalid") || !strings.Contains(assistantWorkspaceSystemPrompt, "git config --local") {
		t.Fatalf("workspace prompt missing Tier 2 Git identity instructions")
	}
}
