// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestProtectedMemory_UpgradesBodiesAndConflictWithoutChangingQueries(t *testing.T) {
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
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.applyMigrations(ctx, scripts[:32]); err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	const original = "Legacy body contains an identifiable indexing phrase."
	const candidate = "Legacy conflict contains unique reviewed content."
	if _, err := store.db.ExecContext(ctx, `INSERT INTO memories(project,task_id,scope,owner,key,version,body,author,created)
		VALUES('demo','','file','','shared/AGENTS.md',1,?,'owner',1000),('demo','','project','','notes',1,?,'owner',1000)`, original, original); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `INSERT INTO memory_file_sync_conflicts
		(project,id,machine,logical_path,base_version,observed_version,incoming_body,incoming_digest,created_at,created_by)
		VALUES('demo','legacy-conflict','shared','AGENTS.md',0,1,?,?,1001,'owner')`, candidate, hash(candidate)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	assertEncrypted := func(query, plain string) {
		t.Helper()
		var stored []byte
		if err := store.db.QueryRowContext(ctx, query).Scan(&stored); err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(stored, []byte(plain)) {
			t.Error("protected Hub column still contains fixture plaintext")
		}
	}
	assertEncrypted(`SELECT body FROM memories WHERE project='demo' AND key='notes' AND version=1`, original)
	assertEncrypted(`SELECT incoming_body FROM memory_file_sync_conflicts WHERE project='demo' AND id='legacy-conflict'`, candidate)
	for _, path := range []string{filename, filename + "-wal"} {
		image, err := os.ReadFile(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		if bytes.Contains(image, []byte(original)) || bytes.Contains(image, []byte(candidate)) {
			t.Fatal("migration retained fixture plaintext in the database image or WAL")
		}
	}
	search, err := store.SearchMemory(ctx, owner, MemoryQuery{Project: "demo", Text: "IDENTIFIABLE INDEXING"})
	if err != nil || len(search) != 1 || search[0].Body != original {
		t.Fatalf("upgraded memory search: %v %v", search, err)
	}
	page, err := store.ListMemory(ctx, owner, MemoryCatalogQuery{Project: "demo"})
	if err != nil || len(page.Items) != 1 || page.Items[0].Size != len(original) || page.Items[0].Preview != original {
		t.Fatalf("upgraded memory catalog: %v %v", page, err)
	}
	legacy, err := store.GetMemoryFileConflict(ctx, owner, MemoryFileConflictRef{Project: "demo", ConflictID: "legacy-conflict"})
	if err != nil || legacy.Incoming != candidate || legacy.Current == nil || legacy.Current.Body != original {
		t.Fatalf("upgraded conflict: %v %v", legacy, err)
	}
	const newRaw = "New body password=fixture123456789" // gitleaks:allow (plaintext test fixture for at-rest encryption)
	const newBody = "New body [REDACTED]"
	stored, err := store.PutMemory(ctx, owner, MemoryInput{MemoryQuery: MemoryQuery{Project: "demo", Key: "notes"}, Body: newRaw})
	if err != nil || stored.Version != 2 || stored.Body != newBody {
		t.Fatalf("write protected memory: %v %v", stored, err)
	}
	assertEncrypted(`SELECT body FROM memories WHERE project='demo' AND key='notes' AND version=2`, newBody)
	worker, err := store.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "search reader", Scope: "read"})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := store.Authenticate(ctx, worker.Token, "fixture-owner-credential-for-memory-reads")
	if err != nil {
		t.Fatal(err)
	}
	query := MemoryQuery{Project: "demo", Text: "redacted"}
	if found, err := store.SearchMemory(ctx, reader, query); err != nil || len(found) != 1 || found[0].Body != newBody {
		t.Fatalf("reader could not search authorized memory: %v", err)
	}
	if err := store.RevokeAgent(ctx, owner, reader.ID); err != nil {
		t.Fatal(err)
	}
	if found, err := store.SearchMemory(ctx, reader, query); err == nil || len(found) != 0 {
		t.Fatal("a cached actor read a memory after token revocation")
	}
}
