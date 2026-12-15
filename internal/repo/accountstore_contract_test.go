// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"github.com/go-sql-driver/mysql"
)

func TestSQLiteExecutionAccountStoreContract(t *testing.T) {
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	first, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.Close)
	second, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	testExecutionAccountStore(t, first, second)
}

func TestPostgresExecutionAccountStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_ACCOUNTSTORE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_ACCOUNTSTORE_DSN to a fresh PostgreSQL execution fixture")
	}
	store, err := OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testExecutionAccountStore(t, store, store)
}

func TestMySQLExecutionAccountStoreContract(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_ACCOUNTSTORE_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MYSQL_ACCOUNTSTORE_DSN to a fresh MySQL execution fixture")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid MySQL account store fixture configuration")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || config.Net != "tcp" || host != "127.0.0.1" || !strings.HasPrefix(config.DBName, "mantis_test_") {
		t.Fatal("MySQL account store fixture requires an empty mantis_test_* database on 127.0.0.1")
	}
	store, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testExecutionAccountStore(t, store, store)
}

func testExecutionAccountStore(t *testing.T, first, second *Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	if needed, err := first.NeedsLocalBootstrap(); err != nil || !needed {
		t.Fatalf("expected an isolated fixture without existing admins: needed=%t error=%v", needed, err)
	}
	const password = "fixture-local-account-password"
	const provider = "fixture-provider-credential"
	const login = "Fixture-Provider"
	if err := first.PutUser(domain.User{LoginName: login, CodeBuddyAPIKey: provider}); err != nil {
		t.Fatal(err)
	}
	profile, found, err := first.IdentityByLogin("fixture-provider")
	if err != nil || !found || profile.ID <= 0 || profile.CodeBuddyAPIKey != "" {
		t.Fatalf("identity query missed the authoritative login or loaded a private config: found=%t error=%v", found, err)
	}
	policy := accountstore.SignupPolicy{AllowSignup: true, AllowBootstrap: true}
	if _, _, err := second.RegisterLocalAccount("fixture-provider", password, policy); !errors.Is(err, accountstore.ErrLoginTaken) ||
		first.CheckLocalPassword(profile.ID, password) {
		t.Fatalf("local signup took over a case-variant provider login: %v", err)
	}
	var writers sync.WaitGroup
	start := make(chan struct{})
	type registered struct {
		user  domain.User
		first bool
		err   error
	}
	const count = 6
	results := make(chan registered, count)
	for n := range count {
		writers.Go(func() {
			<-start
			store := first
			if n%2 == 1 {
				store = second
			}
			u, first, err := store.RegisterLocalAccount(fmt.Sprintf("fixture-sql-account-%d", n), password, policy)
			results <- registered{u, first, err}
		})
	}
	close(start)
	writers.Wait()
	close(results)
	admins := 0
	for result := range results {
		if result.err != nil || result.user.ID <= 0 || domain.IsPlatformAdmin(result.user) != result.first {
			t.Fatalf("invalid concurrent account signup: id=%d first=%t error=%v", result.user.ID, result.first, result.err)
		}
		if result.first {
			admins++
		}
	}
	if admins != 1 {
		t.Fatalf("concurrent signup elected %d administrators", admins)
	}
	if err := first.SetUserPlatformRole(profile.ID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	updated, err := second.RefreshIdentity(domain.User{ID: profile.ID, LoginName: login, ChineseName: "Updated profile", CodeBuddyAPIKey: "must-not-replace"})
	if err != nil || !domain.IsPlatformAdmin(updated) || updated.ChineseName != "Updated profile" || updated.CodeBuddyAPIKey != "" {
		t.Fatal("identity refresh lost role/profile or disclosed a credential")
	}
	if full, ok := first.User(profile.ID); !ok || full.CodeBuddyAPIKey != provider || !domain.IsPlatformAdmin(full) {
		t.Fatal("identity refresh overwrote provider configuration or platform role")
	}
}
