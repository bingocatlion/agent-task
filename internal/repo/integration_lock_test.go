// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestPostgresIntegrationLockBetweenPools(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_INTEGRATION_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_INTEGRATION_DSN to a fresh PostgreSQL execution fixture")
	}
	s, err := OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	other, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { other.Close() })
	ctx := t.Context()
	const repository = "shared-repo"
	release, err := s.LockIntegration(ctx, repository, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	key := integrationLockName(repository)
	if unexpectedRelease, err := lockPostgresIntegration(ctx, other, key, 0); err == nil {
		unexpectedRelease()
		t.Fatal("another connection acquired the held repository lock")
	}
	if unexpectedRelease, err := lockPostgresIntegration(ctx, other, key, 25*time.Millisecond); err == nil {
		unexpectedRelease()
		t.Fatal("another connection acquired the held repository lock while waiting")
	} else {
		var dbErr *pgconn.PgError
		if !errors.As(err, &dbErr) || dbErr.Code != "55P03" {
			t.Fatalf("expected the PostgreSQL lock timeout, got %v", err)
		}
	}
	otherRelease, err := lockPostgresIntegration(ctx, other, integrationLockName("different-repo"), 0)
	if err != nil {
		t.Fatalf("separate repository was blocked: %v", err)
	}
	otherRelease()
	release()
	nextRelease, err := lockPostgresIntegration(ctx, other, key, 0)
	if err != nil {
		t.Fatalf("repository lock remained held after rollback: %v", err)
	}
	nextRelease()
}
