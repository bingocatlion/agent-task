package hub

import (
	"path/filepath"
	"slices"
	"testing"
)

func TestMemoryMigration_RetainsExistingRevisionAndMakesDeleteAtomic(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "memory-v24.sqlite"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const versionBefore = 24
	before, err := store.applyMigrations(ctx, scripts[:versionBefore])
	if err != nil {
		t.Fatal(err)
	}
	exec := func(query string) {
		t.Helper()
		if _, err := store.db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO projects(id) VALUES('legacy')")
	exec(`INSERT INTO memories(project,task_id,scope,owner,key,version,body,author,created)
		VALUES('legacy','','project','','review',1,'Older published content','owner',10),
		      ('legacy','','project','','review',2,'Current published content','owner',20)`)
	after, err := store.Migrate(ctx)
	if err != nil || after.Version < 25 || len(after.History) < 25 || !slices.Equal(after.History[:versionBefore], before.History) {
		t.Fatalf("SQL 24 history did not survive migration: %v", err)
	}
	owner := Actor{ID: "owner", Owner: true}
	ref := MemoryRef{Project: "legacy", Scope: "project", Key: "review"}
	latest, err := store.GetMemory(ctx, owner, ref)
	if err != nil || latest.Version != 2 || latest.Body != "Current published content" {
		t.Fatalf("legacy revision is missing after migration: %v", err)
	}
	in := MemoryDeleteInput{MemoryRef: ref, ExpectedVersion: 2, RequestID: "fixture-atomic-delete"}
	exec(`CREATE TRIGGER reject_memory_event BEFORE INSERT ON events WHEN NEW.kind='memory_deleted'
		BEGIN SELECT RAISE(ABORT,'fixture rejection of audit write'); END`)
	if _, err := store.DeleteMemory(ctx, owner, in); err == nil {
		t.Fatal("a failing audit event reported a completed deletion")
	}
	var tombstones int
	if err := store.db.QueryRowContext(ctx, "SELECT count(*) FROM memory_tombstones").Scan(&tombstones); err != nil || tombstones != 0 {
		t.Fatalf("deletion was visible after the failed event: %d %v", tombstones, err)
	}
	exec("DROP TRIGGER reject_memory_event")
	deleted, err := store.DeleteMemory(ctx, owner, in)
	if err != nil || deleted.ThroughVersion != 2 {
		t.Fatalf("retry did not finish the original delete: %v", err)
	}
	legacy, err := store.MemoryHistory(ctx, owner, MemoryQuery{Project: ref.Project, Scope: ref.Scope, Key: ref.Key})
	if err != nil || len(legacy) != 0 {
		t.Fatalf("an archived version was visible after deletion: %v", err)
	}
	var preserved int
	if err := store.db.QueryRowContext(ctx, "SELECT count(*) FROM memories WHERE project='legacy' AND key='review'").Scan(&preserved); err != nil || preserved != 2 {
		t.Fatalf("soft deletion did not preserve original data for retention: %d %v", preserved, err)
	}
}

func TestMemoryMigration_UpgradesV30AndFencesReviewedDeletion(t *testing.T) {
	ctx := t.Context()
	filename := filepath.Join(t.TempDir(), "memory-v30.sqlite")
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
	const previousVersion = 30
	before, err := store.applyMigrations(ctx, scripts[:previousVersion])
	if err != nil {
		t.Fatal(err)
	}
	owner := Actor{ID: "owner", Owner: true}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	file := MemoryFileRef{Project: "demo", Machine: "shared", LogicalPath: "CLAUDE.local.md"}
	if _, err := store.db.ExecContext(ctx, `INSERT INTO memories(project,task_id,scope,owner,key,version,body,author,created)
		VALUES('demo','','file','','shared/CLAUDE.local.md',1,'SQL 30 backup','owner',10)`); err != nil {
		t.Fatal(err)
	}
	after, err := store.Migrate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.Version < 31 || len(after.History) < 31 || !slices.Equal(before.History, after.History[:previousVersion]) {
		t.Fatal("SQL 31 migration did not preserve the previous history")
	}
	const candidate = "Independently edited memory"
	zero := 0
	input := MemoryFileSyncInput{MemoryFileInput: MemoryFileInput{MemoryFileRef: file, Content: candidate, ExpectedVersion: &zero}, RequestID: "saved-file-conflict"}
	staged, err := store.SyncMemoryFile(ctx, owner, input)
	if err != nil || staged.State != "conflict" || staged.Head.Version != 1 {
		t.Fatalf("preserving the pre-migration backup: %+v %v", staged, err)
	}
	// A separate Hub opens the same database after the original write.
	second, err := Open(filename, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := second.Close(); err != nil {
			t.Error(err)
		}
	})
	replay, err := second.SyncMemoryFile(ctx, owner, input)
	if err != nil || staged != replay {
		t.Fatalf("conflict replay from another connection: %+v %v", replay, err)
	}
	ref := MemoryFileConflictRef{Project: "demo", ConflictID: staged.ConflictID}
	review, err := second.GetMemoryFileConflict(ctx, owner, ref)
	if err != nil || review.Current == nil || review.Current.Body != "SQL 30 backup" || review.Incoming != candidate {
		t.Fatalf("review did not show the retained SQL 30 backup: %v", err)
	}
	key, err := memoryFileReference(owner, file)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.DeleteMemory(ctx, owner, MemoryDeleteInput{MemoryRef: key, ExpectedVersion: 1, RequestID: "delete-old-backup"}); err != nil {
		t.Fatal(err)
	}
	in := MemoryFileResolutionInput{MemoryFileConflictRef: ref, ExpectedVersion: 1, RequestID: "approve-conflict", Resolution: "incoming"}
	if _, err := second.ResolveMemoryFileConflict(ctx, owner, in); PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("reviewed live version was accepted after deletion: %v", err)
	}
	deleted, err := second.GetMemoryFileConflict(ctx, owner, ref)
	if err != nil || !deleted.Head.Deleted || deleted.Head.Digest != "" || deleted.Observed != nil || deleted.Current != nil {
		t.Fatalf("review exposed a deleted version: %v", err)
	}
	in.ExpectedDeleted = true
	resolved, err := second.ResolveMemoryFileConflict(ctx, owner, in)
	if err != nil || resolved.Head.Deleted || resolved.Head.Version != 2 || resolved.State != "resolved" {
		t.Fatalf("explicit decision did not create a new version: %+v %v", resolved, err)
	}
}
