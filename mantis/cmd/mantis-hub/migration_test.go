package main

import (
	"context"
	"database/sql"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The normal serve command must upgrade an existing database before reporting healthy.
func TestServeAutomaticallyAuditsLegacyDatabase(t *testing.T) {
	t.Setenv("MANTIS_OWNER_TOKEN", "owner-key-for-migration-startup-test")
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	legacy, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"001_init.sql", "002_dispatches.sql"} {
		body, err := os.ReadFile(filepath.Join("../../hub/migrations", name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := legacy.ExecContext(t.Context(), string(body)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := legacy.ExecContext(t.Context(), "INSERT INTO projects(id) VALUES('retained')"); err != nil {
		t.Fatal(err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	available, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := available.Addr().String()
	if err := available.Close(); err != nil {
		t.Fatal(err)
	}

	// The fixture upgrades from SQL 002 through the current catalog under -race.
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(ctx, []string{"serve", "-db", path, "-listen", addr}) }()
	client := &http.Client{Timeout: 100 * time.Millisecond}
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := client.Do(req)
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				break
			}
		}
		select {
		case err := <-done:
			t.Fatalf("the Hub exited before serving an upgraded database: %v", err)
		case <-ctx.Done():
			t.Fatal("Hub startup timed out")
		case <-time.After(10 * time.Millisecond):
		}
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var backfilled, applied, retained int
	if err := db.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM schema_migrations WHERE origin='legacy'),
		(SELECT count(*) FROM schema_migrations WHERE origin='applied'),
		(SELECT count(*) FROM projects WHERE id='retained')`).Scan(&backfilled, &applied, &retained); err != nil {
		t.Fatal(err)
	}
	if backfilled != 2 || applied < 1 || retained != 1 {
		t.Fatalf("unexpected startup upgrade: legacy=%d applied=%d retained=%d", backfilled, applied, retained)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestDatabaseDriver_RejectsSQLiteFlagsAndDoesNotStartUnsupportedPostgresRuntime(t *testing.T) {
	t.Setenv("MANTIS_DB_DRIVER", "postgres")
	t.Setenv("MANTIS_POSTGRES_DSN", "")
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "must-not-be-created.sqlite")
	for _, operation := range []string{"init", "db-status", "serve"} {
		err := run(ctx, []string{operation, "-db", path})
		if err == nil || !strings.Contains(err.Error(), "postgres") {
			t.Fatalf("%s did not reject the unsupported PostgreSQL path: %v", operation, err)
		}
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("explicit PostgreSQL selection created a SQLite database: %v", err)
	}
}
