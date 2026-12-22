// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestCrossProjectTaskLinkCutoverRejectsRowsAndSurvivingReceipts(t *testing.T) {
	ctx := t.Context()
	directory := t.TempDir()
	db, err := Open(filepath.Join(directory, "source.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	schema := NewSchema(db, nil)
	if _, err := schema.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO projects(id) VALUES ('source'),('target');
		INSERT INTO tasks(id,project,change_key,spec_key,title,fingerprint,position,status) VALUES
			('left','source','plan','left','Source task','src',1,'todo'),
			('right','target','plan','right','Target task','tgt',1,'todo');`); err != nil {
		t.Fatal(err)
	}
	insert := `INSERT INTO task_links(id,source_project,source_task_id,target_project,target_task_id,relation,created_by,created_at)
		VALUES (?,?,?,?,?,'related','owner',1)`
	if _, err := db.ExecContext(ctx, insert, "wrong-project", "target", "left", "source", "right"); err == nil {
		t.Fatal("task link accepted mismatched project/task coordinates")
	}
	if _, err := db.ExecContext(ctx, insert, "valid", "source", "left", "target", "right"); err != nil {
		t.Fatal(err)
	}
	rejectCutover := func() {
		t.Helper()
		if _, err := schema.ChangeCutover(ctx, "freeze", "link-cutover", 1); err == nil || !strings.Contains(err.Error(), "cross-project task links") {
			t.Fatalf("SQLite allowed unsupported link data to be frozen for cutover: %v", err)
		}
		if _, err := ProjectCutoverImage(ctx, db, "fixture", "", directory); err == nil || !strings.Contains(err.Error(), "cross-project task links") {
			t.Fatalf("SQLite allowed projecting unsupported link data to a team backend: %v", err)
		}
	}
	rejectCutover()
	if _, err := db.ExecContext(ctx, `INSERT INTO command_receipts (project,principal,kind,request_id,fingerprint,credential_fingerprint,body)
		VALUES ('source','owner',?,'key','digest','','{}')`, storage.CreateTaskLinkCommand); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM tasks WHERE id='right'`); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM task_links`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("deleting a target should remove its live relationship: %d rows, %v", count, err)
	}
	rejectCutover()
	if _, err := db.ExecContext(ctx, `DELETE FROM command_receipts`); err != nil {
		t.Fatal(err)
	}
	if _, err := schema.ChangeCutover(ctx, "freeze", "clear-fixture", 1); err != nil {
		t.Fatalf("empty task link storage should permit an ordinary source freeze: %v", err)
	}
}
