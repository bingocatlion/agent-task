// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestCutoverAuditRejectsMissingBusinessTableFence(t *testing.T) {
	ctx := t.Context()
	db, err := Open(filepath.Join(t.TempDir(), "frozen.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	schema := NewSchema(db, nil)
	if _, err := schema.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := schema.ChangeCutover(ctx, "freeze", "audit-proof", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "DROP TRIGGER mantis_cutover_fence_update_agents"); err != nil {
		t.Fatal(err)
	}
	if _, err := schema.Audit(ctx); err == nil || !strings.Contains(err.Error(), "mantis_cutover_fence_update_agents") {
		t.Fatalf("audit accepted a missing credential writer fence: %v", err)
	}
}

func TestCutoverContentAuditRequiresFinishedProtection(t *testing.T) {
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
	missingKeyring := filepath.Join(directory, "absent.json")
	clean, err := ProjectCutoverImage(ctx, db, "fixture", missingKeyring, directory)
	if err != nil || clean.Deferred["hub_content_identity"] != 0 {
		t.Fatalf("empty source content audit = %v, %v", clean.Deferred, err)
	}
	for _, pending := range []struct{ documents, memory int }{{1, 0}, {0, 1}} {
		if _, err := db.ExecContext(ctx, `UPDATE hub_content_identity SET document_cleanup_required=?,memory_cleanup_required=? WHERE singleton=1`, pending.documents, pending.memory); err != nil {
			t.Fatal(err)
		}
		if _, err := ProjectCutoverImage(ctx, db, "fixture", missingKeyring, directory); err == nil || !strings.Contains(err.Error(), "finish SQLite content protection and cleanup") {
			t.Fatalf("cutover accepted unfinished content maintenance %+v: %v", pending, err)
		}
	}
}
