package hub_test

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"mantis.local/mantis/hub"
)

// A second startup must preserve the receipts and refuse changed history.
func TestHubSQLHistoryIsRecordedAndChecked(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	store, err := hub.Open(path, hub.Options{})
	requireNoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	requireNoError(t, store.Init(ctx))
	db, err := sql.Open("sqlite", path)
	requireNoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	read := func() string {
		t.Helper()
		var name, digest, origin, at string
		err := db.QueryRowContext(ctx, "SELECT filename,sha256,origin,recorded_at FROM schema_migrations WHERE version=1").
			Scan(&name, &digest, &origin, &at)
		requireNoError(t, err)
		contents, err := os.ReadFile(filepath.Join("migrations", name))
		requireNoError(t, err)
		want := sha256.Sum256(contents)
		if name != "001_init.sql" || origin != "applied" || digest != hex.EncodeToString(want[:]) || at == "" {
			t.Fatalf("bad migration receipt: %q %q %q %q", name, digest, origin, at)
		}
		return at
	}
	first := read()
	requireNoError(t, store.Init(ctx))
	if again := read(); again != first {
		t.Fatalf("initialization rewrote its existing audit receipt: %q / %q", first, again)
	}
	_, err = db.ExecContext(ctx, "UPDATE schema_migrations SET sha256='changed' WHERE version=1")
	requireNoError(t, err)
	if err := store.Init(ctx); err == nil {
		t.Fatal("modified migration history was accepted")
	}
}
