// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestMemorySearchIndex_RefreshesCommittedChangesAndRebuilds(t *testing.T) {
	ctx := t.Context()
	filename := filepath.Join(t.TempDir(), "hub.sqlite")
	store, err := Open(filename, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const ownerKey = "local-search-index-acceptance-owner-fixture"
	owner, err := store.Authenticate(ctx, ownerKey, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	for _, fixture := range []struct{ scope, key, body string }{
		{"project", "shared", "Shared searchable reference 研发手册"},
		{"agent", "private", "Private searchable reference"},
	} {
		if _, err := store.PutMemory(ctx, owner, MemoryInput{MemoryQuery: MemoryQuery{Project: "demo", Scope: fixture.scope, Key: fixture.key},
			Body: fixture.body}); err != nil {
			t.Fatal(err)
		}
	}
	query := MemoryQuery{Project: "demo", Text: "searchable reference"}
	if found, err := store.SearchMemory(ctx, owner, query); err != nil || len(found) != 2 {
		t.Fatalf("initial search: %d matches, %v", len(found), err)
	}
	var indexed int
	if err := store.db.QueryRowContext(ctx, `SELECT count(*) FROM temp.hub_memory_fts`).Scan(&indexed); err != nil || indexed != 1 {
		t.Fatalf("authorized projection should contain shared text only: %d, %v", indexed, err)
	}
	peer, err := Open(filename, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := peer.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, term := range []string{"研发手册", "研发"} {
		if found, err := peer.SearchMemory(ctx, owner, MemoryQuery{Project: "demo", Text: term}); err != nil || len(found) != 1 {
			t.Fatalf("indexed or short Chinese query failed: %q, %d, %v", term, len(found), err)
		}
	}
	if _, err := store.PutMemory(ctx, owner, MemoryInput{MemoryQuery: MemoryQuery{Project: "demo", Key: "shared"},
		Body: "Updated shared searchable reference"}); err != nil {
		t.Fatal(err)
	}
	if found, err := peer.SearchMemory(ctx, owner, MemoryQuery{Project: "demo", Text: "updated shared"}); err != nil || len(found) != 1 || found[0].Version != 2 {
		t.Fatalf("search did not catch up after commit: %d matches, %v", len(found), err)
	}
	if _, err := store.DeleteMemory(ctx, owner, MemoryDeleteInput{MemoryRef: MemoryRef{Project: "demo", Key: "shared"},
		ExpectedVersion: 2, RequestID: "delete-indexed-memory"}); err != nil {
		t.Fatal(err)
	}
	if found, err := store.SearchMemory(ctx, owner, query); err != nil || len(found) != 1 || found[0].Key != "private" {
		t.Fatalf("retired candidates were searchable: %d matches, %v", len(found), err)
	}
	if err := store.db.QueryRowContext(ctx, `SELECT count(*) FROM temp.hub_memory_fts`).Scan(&indexed); err != nil || indexed != 0 {
		t.Fatalf("retired words remain in the projection: %d, %v", indexed, err)
	}
	if found, err := peer.SearchMemory(ctx, owner, query); err != nil || len(found) != 1 || found[0].Key != "private" {
		t.Fatalf("documents remained visible in a peer after deletion: %d %v", len(found), err)
	}
	if _, err := store.PutMemory(ctx, owner, MemoryInput{MemoryQuery: MemoryQuery{Project: "demo", Key: "replacement"},
		Body: "Rebuild from authorized ciphertext"}); err != nil {
		t.Fatal(err)
	}
	handler, err := NewHandler(store, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, APIPrefix+"/memory/search/rebuild", bytes.NewBufferString(`{"project":"demo"}`))
	request.Header.Set("Authorization", "Bearer "+ownerKey)
	writer := httptest.NewRecorder()
	handler.ServeHTTP(writer, request)
	var report struct {
		Indexed int `json:"indexed"`
	}
	if writer.Code != 200 || json.Unmarshal(writer.Body.Bytes(), &report) != nil || report.Indexed != 1 {
		t.Fatalf("rebuild result: %d %s", writer.Code, writer.Body.String())
	}
	if _, err := peer.db.ExecContext(ctx, `DROP TABLE temp.hub_memory_fts`); err != nil {
		t.Fatal(err)
	}
	if found, err := peer.SearchMemory(ctx, owner, MemoryQuery{Project: "demo", Text: "authorized ciphertext"}); err != nil || len(found) != 1 {
		t.Fatalf("a missing projection did not rebuild safely: %d matches, %v", len(found), err)
	}
	for _, path := range []string{filename, filename + "-wal"} {
		contents, err := os.ReadFile(path)
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		if bytes.Contains(contents, []byte("authorized ciphertext")) {
			t.Fatal("memory projection leaked searchable plaintext onto disk")
		}
	}
}
