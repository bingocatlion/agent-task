package hub

import (
	"encoding/json"
	"slices"
	"testing"
)

func TestTaskSnapshotMigration_BackfillsExistingCheckpoint(t *testing.T) {
	ctx := t.Context()
	store, err := Open(t.TempDir()+"/legacy-snapshot.sqlite", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	scripts, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const previousVersion = 23
	before, err := store.applyMigrations(ctx, scripts[:previousVersion])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, "INSERT INTO projects(id) VALUES('legacy')"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `INSERT INTO tasks(id,project,change_key,spec_key,title,fingerprint,position,status)
		VALUES ('legacy-task','legacy','sample','1.1','Old work','sample',1,'todo')`); err != nil {
		t.Fatal(err)
	}
	original := Snapshot{NextStep: "Finish the investigation", Branch: "feature/previous"}
	body, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, "INSERT INTO snapshots(task_id,author,payload,updated) VALUES('legacy-task','previous',?,10)", string(body)); err != nil {
		t.Fatal(err)
	}
	after, err := store.Migrate(ctx)
	if err != nil || after.Version < 24 || len(after.History) < 24 ||
		!slices.Equal(before.History, after.History[:previousVersion]) {
		t.Fatalf("legacy ledger was not retained by migration: %v", err)
	}
	got, err := store.latestTaskSnapshot(ctx, Actor{ID: "owner", Owner: true}, taskInput{Project: "legacy", TaskID: "legacy-task"})
	if err != nil || got.Version != 1 || got.Author != "previous" || got.SavedAt.UnixMilli() != 10 || got.Snapshot.NextStep != original.NextStep {
		t.Fatalf("old checkpoint was not retained: %+v %v", got, err)
	}
}
