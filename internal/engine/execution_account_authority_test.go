// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"errors"
	"net"
	"os"
	"testing"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"

	"github.com/go-sql-driver/mysql"
)

type selectedAccountReadFixture struct {
	accountstore.Store
	user domain.User
	err  error
}

func (fixture selectedAccountReadFixture) ReadRunEvalAccount(int64) (domain.User, bool, error) {
	return fixture.user, true, fixture.err
}

func TestExecutionCredentialsRespectSelectedAccountAuthority(t *testing.T) {
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testSelectedExecutionAccountAuthority(t, selected)
}

func TestMySQLExecutionCredentialsRespectSelectedAccountAuthority(t *testing.T) {
	testSelectedExecutionAccountAuthority(t, openMySQLExecutionAccountFixture(t))
}

func openMySQLExecutionAccountFixture(t *testing.T) *repo.Store {
	t.Helper()
	return openMySQLExecutionFixture(t, "MANTIS_TEST_MYSQL_EXECUTION_ACCOUNTS_DSN", "mantis_test_execution_model_accounts")
}

func openMySQLExecutionFixture(t *testing.T, env, database string) *repo.Store {
	t.Helper()
	dsn := os.Getenv(env)
	if dsn == "" {
		t.Skip("isolated loopback MySQL execution database required")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || config.Net != "tcp" || config.DBName != database {
		t.Fatal("execution test requires its dedicated MySQL database")
	}
	if host, _, err := net.SplitHostPort(config.Addr); err != nil || host != "127.0.0.1" {
		t.Fatal("execution test requires a loopback MySQL database")
	}
	selected, err := repo.Open(dsn)
	if err != nil {
		t.Fatalf("cannot open disposable MySQL database (%T)", err)
	}
	t.Cleanup(selected.Close)
	return selected
}

func testSelectedExecutionAccountAuthority(t *testing.T, selected *repo.Store) {
	t.Helper()
	open := func() *repo.Store {
		t.Helper()
		store, err := repo.OpenTest()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(store.Close)
		return store
	}
	primary := open()
	const ownerID = 429
	const host = "github.com"
	const sshHost = "git-ssh.example.test:2222"
	const sshRemote = "ssh://git@git-ssh.example.test:2222/team/app.git"
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	owner := domain.User{ID: ownerID, StaffID: 429, LoginName: "execution-owner"}
	must(primary.PutUser(owner))
	must(selected.PutUser(owner))
	_, err := primary.UpdateUserCredentials(ownerID, repo.UserCredentialUpdate{
		CodeBuddyAPIKey: "primary-codebuddy-fixture", CodexAPIKey: "primary-codex-fixture", ClaudeCodeAPIKey: "primary-claude-fixture",
	})
	must(err)
	_, err = selected.UpdateUserCredentials(ownerID, repo.UserCredentialUpdate{
		CodeBuddyAPIKey: "selected-codebuddy-fixture", CodexAPIKey: "selected-codex-fixture", ClaudeCodeAPIKey: "selected-claude-fixture",
		AgentCLICredentials: map[string]repo.AgentCLICredentialUpdate{runtime.AgentCLIKimi: {APIKey: "selected-kimi-fixture"}},
	})
	must(err)
	must(primary.SaveGitHTTPCredential(ownerID, "", domain.GitHTTPCredentialSecret{
		GitHTTPCredential: domain.GitHTTPCredential{Host: host, Platform: domain.GitPlatformGitHub}, Token: "primary-git-fixture",
	}))
	must(selected.SaveGitHTTPCredential(ownerID, "", domain.GitHTTPCredentialSecret{
		GitHTTPCredential: domain.GitHTTPCredential{Host: host, Platform: domain.GitPlatformGitHub}, Token: "selected-git-fixture",
	}))
	must(primary.SaveGitSSHKey(ownerID, "", sshHost, "Primary key", "primary-ssh-fixture"))
	must(selected.SaveGitSSHKey(ownerID, "", sshHost, "Selected key", "selected-ssh-fixture"))
	e := NewWithExecutionConfiguration(primary, runtime.NewManager(t.TempDir()), nil, nil, ExecutionConfiguration{Accounts: selected.UsersRepo})
	run := domain.Run{
		ExecutionContext: domain.TelemetryContext{ResponsibleUserID: ownerID, ProjectID: "welcome"},
		Repository:       domain.RepositoryContext{RepositoryID: "git-fixture", Provider: domain.RepositoryProviderSSH, CloneURL: sshRemote},
	}
	got := e.resolveRunCredentials(run)
	if got.CodeBuddy.APIKey != "selected-codebuddy-fixture" || got.CodeBuddy.Sponsored || got.Codex.APIKey != "selected-codex-fixture" ||
		got.ClaudeCode.APIKey != "selected-claude-fixture" || got.AgentCLI[runtime.AgentCLIKimi].APIKey != "selected-kimi-fixture" {
		t.Fatal("execution did not load the selected account's personal providers")
	}
	if got.GitHTTPCredentials[host].Token != "selected-git-fixture" || got.GitSSHKeys[sshRemote] != "selected-ssh-fixture" {
		t.Fatal("execution loaded credentials outside the selected account")
	}
	terminal := e.WorkspaceTerminalGitCredentials(t.Context(), run, ownerID)
	if terminal.HTTPS[host].Token != "selected-git-fixture" || terminal.SSHKeys[sshRemote] != "selected-ssh-fixture" {
		t.Fatal("the terminal did not use the same credential source as execution")
	}
	primaryDefault := NewWithExecutionConfiguration(primary, runtime.NewManager(t.TempDir()), nil, nil, ExecutionConfiguration{})
	provided := primaryDefault.resolveRunCredentials(run)
	if provided.GitHTTPCredentials[host].Token != "primary-git-fixture" || provided.GitSSHKeys[sshRemote] != "primary-ssh-fixture" {
		t.Fatal("the default primary backend no longer supplies its existing Git credentials")
	}
	replay := run
	replay.ExecutionContext.Purpose = domain.RunPurposeEvolutionReplay
	got = e.resolveRunCredentials(replay)
	if got.Codex.APIKey != "selected-codex-fixture" || len(got.GitHTTPCredentials)+len(got.GitSSHKeys)+len(got.Extra)+len(got.MCPServers) != 0 {
		t.Fatal("replay did not isolate selected model credentials from side-effect credentials")
	}

	_, err = selected.UpdateUserCredentials(ownerID, repo.UserCredentialUpdate{CodexAPIKeyClear: true, CodeBuddyAPIKeyClear: true})
	must(err)
	got = e.resolveRunCredentials(run)
	access := e.sopExecutorAccess(run.ExecutionContext)
	if got.Codex.APIKey != "" || got.CodeBuddy.APIKey != "" || got.CodeBuddy.Sponsored || access.hasCredential("codex") || access.hasCredential("codebuddy") {
		t.Fatal("execution or model selection restored a cleared key from the primary account")
	}
	other := owner
	other.LoginName = "same-id-different-account"
	other.CodexAPIKey = "other-selected-provider-fixture"
	table := []struct {
		name     string
		accounts ExecutionConfiguration
		wantKey  string
	}{
		{"same numeric ID with different login", ExecutionConfiguration{Accounts: selectedAccountReadFixture{user: other}}, other.CodexAPIKey},
		{"provider read failure", ExecutionConfiguration{Accounts: selectedAccountReadFixture{user: owner, err: errors.New("fixture unavailable")}}, ""},
		{"wrong provider identity", ExecutionConfiguration{Accounts: selectedAccountReadFixture{user: domain.User{ID: ownerID + 1, CodexAPIKey: "wrong-id-fixture"}}}, ""},
		{"selected account is missing", ExecutionConfiguration{Accounts: open().UsersRepo}, ""},
	}
	for _, test := range table {
		t.Run(test.name, func(t *testing.T) {
			e.executionConfiguration = test.accounts
			got := e.resolveRunCredentials(run)
			if got.Codex.APIKey != test.wantKey || got.CodeBuddy.APIKey != "" || len(got.GitHTTPCredentials)+len(got.GitSSHKeys)+len(got.Extra)+len(got.MCPServers) != 0 {
				t.Fatal("execution used credentials from an unverified primary identity")
			}
		})
	}
	// An explicit identity-only adapter may identify the owner without
	// authorizing any personal model or Git credentials.
	e.executionConfiguration.Accounts = struct{ accountstore.Store }{selected.UsersRepo}
	got = e.resolveRunCredentials(run)
	if got.ClaudeCode.APIKey != "" || len(got.AgentCLI)+len(got.GitHTTPCredentials)+len(got.GitSSHKeys) != 0 ||
		got.GitUserName != owner.LoginName {
		t.Fatal("the identity-only adapter did not isolate the owner identity from personal credentials")
	}
}
