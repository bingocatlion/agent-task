// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
	"agentflow/internal/projectstore"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"
	"agentflow/internal/tokenstore"

	"github.com/go-sql-driver/mysql"
)

func TestSQLiteAccessStoreContract(t *testing.T) {
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	execution, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(execution.Close)
	testAccessStoreContract(t, execution)
}

func TestPostgresAccessStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_ACCESSSTORE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_ACCESSSTORE_DSN to a fresh PostgreSQL execution fixture")
	}
	execution, err := OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(execution.Close)
	testAccessStoreContract(t, execution)
}

func TestMySQLAccessStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_ACCESSSTORE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MYSQL_ACCESSSTORE_DSN to a fresh MySQL execution fixture")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid MySQL access store fixture")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || config.Net != "tcp" || host != "127.0.0.1" || !strings.HasPrefix(config.DBName, "mantis_test_") {
		t.Fatal("MySQL access store fixture requires a fresh mantis_test_* database on 127.0.0.1")
	}
	execution, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(execution.Close)
	if _, exists := execution.Project("scope-private"); exists {
		t.Fatal("MySQL access store already contains contract fixture")
	}
	testAccessStoreContract(t, execution)
}

func testAccessStoreContract(t *testing.T, execution *Store) {
	t.Helper()
	var projects projectstore.AuthorizationReader = execution.ProjectsRepo
	var issues issuestore.ProjectReader = execution.IssuesRepo
	var runs runstore.AccessReader = execution.RunsRepo
	const owner, viewer, unrelated = 401, 402, 403
	t.Run("account_token_lifecycle", func(t *testing.T) {
		var tokens tokenstore.Store = execution.TokensRepo
		now := time.Now().UTC().Truncate(time.Second)
		expires := now.Add(time.Hour)
		token := domain.APIToken{ID: "scope-credential", UserID: owner, Name: "fixture",
			Prefix: "afp_fixture", TokenHash: "scope-hash", CreatedAt: now, ExpiresAt: &expires}
		if err := tokens.PutAPIToken(token); err != nil {
			t.Fatal(err)
		}
		if list := tokens.APITokens(viewer); list == nil || len(list) != 0 {
			t.Fatalf("another owner should have an empty token list")
		}
		if tokens.RevokeAPIToken(token.ID, viewer, now) {
			t.Fatal("another owner revoked the token")
		}
		read, ok := tokens.ActiveAPITokenByHash(token.TokenHash, now)
		if !ok || read.UserID != owner || read.LastUsedAt == nil || !read.LastUsedAt.Equal(now) {
			t.Fatal("valid token did not resolve with its last-used timestamp")
		}
		if _, ok := tokens.ActiveAPITokenByHash(token.TokenHash, expires); ok {
			t.Fatal("token authenticated at its expiry boundary")
		}
		revoked := now.Add(time.Minute)
		if !tokens.RevokeAPIToken(token.ID, owner, revoked) || tokens.RevokeAPIToken(token.ID, owner, revoked) {
			t.Fatal("owner's token could not be revoked exactly once")
		}
		if _, ok := tokens.ActiveAPITokenByHash(token.TokenHash, revoked); ok {
			t.Fatal("revoked token still authenticates")
		}
		list := tokens.APITokens(owner)
		if len(list) != 1 || list[0].ID != token.ID || list[0].RevokedAt == nil || !list[0].RevokedAt.Equal(revoked) {
			t.Fatal("owner's token audit history lost the revocation")
		}
	})
	t.Run("runner_registry_owner_and_session", func(t *testing.T) {
		var registry runnerstore.Registry = execution.RunnersRepo
		now := time.Now().UTC().Truncate(time.Second)
		expires := now.Add(time.Hour)
		runner := domain.Runner{ID: "scope-machine", OwnerUserID: owner, Name: "fixture",
			SessionTokenHash: "machine-hash", SessionExpiresAt: &expires,
			Status: domain.RunnerStatusOnline, LastSeenAt: &now}
		if err := registry.RegisterRunner(runner, false); err != nil {
			t.Fatal(err)
		}
		foreign := runner
		foreign.OwnerUserID = viewer
		if err := registry.RegisterRunner(foreign, true); !errors.Is(err, runnerstore.ErrNotFound) {
			t.Fatalf("unauthorized machine renewal: %v", err)
		}
		found, ok := registry.RunnerSessionByHash(runner.SessionTokenHash)
		if !ok || found.OwnerUserID != owner {
			t.Fatal("failed renewal altered the original machine owner or session")
		}
		if err := registry.MarkRunnerOffline(runner.ID, now); err != nil {
			t.Fatal(err)
		}
		found, ok = registry.RunnerSessionByHash(runner.SessionTokenHash)
		if !ok || found.Status != domain.RunnerStatusOffline {
			t.Fatal("disconnect did not retain the original Runner session")
		}
		oldHash := runner.SessionTokenHash
		runner.SessionTokenHash = "rotated-machine-hash"
		if err := registry.RegisterRunner(runner, true); err != nil {
			t.Fatal(err)
		}
		if _, ok := registry.RunnerSessionByHash(oldHash); ok {
			t.Fatal("superseded Runner session still authenticates")
		}
		if err := registry.DeregisterRunner(runner.ID, now); err != nil {
			t.Fatal(err)
		}
		if _, ok := registry.RunnerSessionByHash(runner.SessionTokenHash); ok {
			t.Fatal("removed Runner session still authenticates")
		}
	})
	const private, isolated, open, archived = "scope-private", "scope-isolated", "scope-open", "scope-archived"
	for _, p := range []domain.Project{
		{ID: private, Name: "Private data", OwnerID: owner, Members: []domain.ProjectMember{{UserID: viewer, Role: "viewer"}}},
		{ID: isolated, Name: "Members only", Members: []domain.ProjectMember{{UserID: owner, Role: "member"}}},
		{ID: open, Name: "Open project"},
		{ID: archived, Name: "Archived project", OwnerID: viewer},
	} {
		if err := execution.PutProject(p); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	if err := execution.SetProjectArchived(archived, &now, viewer); err != nil {
		t.Fatal(err)
	}
	if err := execution.DB.Create(&issueRow{
		ID: "scope-issue", Payload: mustJSON(domain.Issue{ID: "scope-issue", ProjectID: private, Description: "private issue content"}),
	}).Error; err != nil {
		t.Fatal(err)
	}
	for _, run := range []domain.Run{
		{ID: "scope-legacy", Status: "succeeded", ExecutionContext: domain.TelemetryContext{IssueID: "scope-issue", ResponsibleUserID: owner}},
		{ID: "scope-direct", Status: "succeeded", ExecutionContext: domain.TelemetryContext{IssueID: "scope-issue", ProjectID: isolated, ResponsibleUserID: owner}},
		{ID: "scope-personal", Status: "succeeded", Kind: domain.RunKindWorkspace, ExecutionContext: domain.TelemetryContext{IssueID: "scope-issue", ResponsibleUserID: owner}},
		{ID: "scope-unbound", Status: "succeeded", ExecutionContext: domain.TelemetryContext{IssueID: "missing-issue", ResponsibleUserID: owner}},
	} {
		if err := execution.PutRun(run); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("membership and visibility metadata", func(t *testing.T) {
		project, found, err := projects.ProjectMembership(private)
		if err != nil || !found || project.ID != private || project.OwnerID != owner ||
			project.Name != "" || !project.HasMember(viewer) || project.HasWritableMember(viewer) {
			t.Fatalf("unexpected role or metadata: %+v %t %v", project, found, err)
		}
		if execution.isMySQL() {
			alias, found, err := projects.ProjectMembership(strings.ToUpper(private))
			if err != nil || !found || alias.ID != private || alias.HasMember(unrelated) {
				t.Fatalf("collation-equivalent ID did not retain its ACL: %+v %t %v", alias, found, err)
			}
		}
		if _, found, err := projects.ProjectMembership("nonexistent-project"); err != nil || found {
			t.Fatalf("missing record confused with failure: %t %v", found, err)
		}
		list, err := projects.ReadableProjectIDs(viewer)
		if err != nil || !list[private] || !list[open] || list[isolated] || list[archived] {
			t.Fatalf("visibility metadata included private or archived data: %+v %v", list, err)
		}
		outside, err := projects.ReadableProjectIDs(unrelated)
		if err != nil || outside[private] || outside[isolated] || outside[archived] || !outside[open] {
			t.Fatalf("legacy open and private scopes diverged: %+v %v", outside, err)
		}
		p, _ := execution.Project(private)
		p.Members = []domain.ProjectMember{}
		if err := execution.PutProject(p); err != nil {
			t.Fatal(err)
		}
		list, err = projects.ReadableProjectIDs(viewer)
		if err != nil || list[private] {
			t.Fatalf("revoked membership remained visible: %+v %v", list, err)
		}
	})

	t.Run("legacy scopes and personal ownership", func(t *testing.T) {
		got, err := issues.IssueProjectID("scope-issue")
		if err != nil || got != private {
			t.Fatalf("legacy issue scope = %q %v", got, err)
		}
		rows, err := issues.IssueProjectIDs([]string{"missing-issue", "scope-issue"})
		if err != nil || len(rows) != 1 || rows["scope-issue"] != private {
			t.Fatalf("issue scopes: %+v %v", rows, err)
		}
		want := map[string]string{"scope-legacy": private, "scope-direct": isolated, "scope-personal": "", "scope-unbound": ""}
		ids := []string{"scope-legacy", "scope-direct", "scope-personal", "scope-unbound", "missing-run"}
		batch, err := runs.RunAccesses(ids)
		if err != nil || len(batch) != len(want) {
			t.Fatalf("batched run scopes: %+v %v", batch, err)
		}
		for id, projectID := range want {
			single, exists, err := runs.RunAccess(id)
			if err != nil || !exists || single != batch[id] || single.ProjectID != projectID ||
				single.PersonalWorkspace != (id == "scope-personal") || single.ResponsibleUserID != owner {
				t.Fatalf("unexpected single or batched scope for %s: %+v %t %v", id, single, exists, err)
			}
		}
		projects, err := runs.RunProjectIDs(ids)
		if err != nil || projects["scope-legacy"] != private || projects["scope-direct"] != isolated || projects["scope-personal"] != "" {
			t.Fatalf("chat run project scope differs from the run guard: %+v %v", projects, err)
		}
	})
}
