// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"github.com/go-sql-driver/mysql"
)

func openSQLiteContractFixture(t *testing.T) func() (*Store, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	return func() (*Store, error) { return OpenSQLite(t.Context(), path) }
}

func openPostgresContractFixture(t *testing.T, env string) func() (*Store, error) {
	t.Helper()
	dsn := os.Getenv(env)
	if dsn == "" {
		t.Skipf("set %s to a migrated PostgreSQL fixture using a runtime role", env)
	}
	target, err := url.Parse(dsn)
	if err != nil || (target.Scheme != "postgres" && target.Scheme != "postgresql") ||
		target.Hostname() != "127.0.0.1" || !strings.HasPrefix(target.Path, "/mantis_test_") ||
		target.Query().Get("sslmode") != "verify-full" {
		t.Fatal("PostgreSQL contract fixture requires a fresh loopback mantis_test_* database with verified TLS")
	}
	return func() (*Store, error) { return OpenPostgresExecution(t.Context(), dsn) }
}

func openMySQLContractFixture(t *testing.T, env string) func() (*Store, error) {
	t.Helper()
	dsn := mySQLContractFixtureDSN(t, env)
	return func() (*Store, error) { return Open(dsn) }
}

func mySQLContractFixtureDSN(t *testing.T, env string) string {
	t.Helper()
	dsn := os.Getenv(env)
	if dsn == "" {
		t.Skipf("set %s to a fresh MySQL fixture", env)
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid MySQL contract fixture")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || config.Net != "tcp" || host != "127.0.0.1" || !strings.HasPrefix(config.DBName, "mantis_test_") {
		t.Fatal("MySQL contract fixture requires a fresh mantis_test_* database on 127.0.0.1")
	}
	return dsn
}
