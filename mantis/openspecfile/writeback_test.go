package openspecfile

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"mantis.local/mantis/hub"
)

// TestWritebackPlan_RejectsEditsAfterPreview checks that applying an obsolete
// plan cannot overwrite a user's intervening local edit.
func TestWritebackPlan_RejectsEditsAfterPreview(t *testing.T) {
	const original = "# Checklist\r\n- [ ] 1.1 Approved\r\n"
	const modified = "# Checklist\r\n- [ ] 1.1 Approved\r\nNew workspace note\r\n"
	path := filepath.Join(t.TempDir(), "tasks.md")
	if err := os.WriteFile(path, []byte(original), 0640); err != nil {
		t.Fatal(err)
	}
	items, err := Parse([]byte(original), false)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := PreviewWriteback(path, []hub.PendingTask{{
		TaskID: "approved", Key: items[0].Entry.Key, Fingerprint: items[0].Entry.Fingerprint, SubmissionRevision: 1,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(modified), 0640); err != nil {
		t.Fatal(err)
	}
	var conflict *Conflict
	if _, err := plan.Apply(); !errors.As(err, &conflict) || conflict.Fingerprint != digest(modified) {
		t.Fatalf("expected conflict with the observed fingerprint, got %v", err)
	}
	content, err := os.ReadFile(path)
	if err != nil || string(content) != modified {
		t.Fatal("writeback lost local edits", err)
	}
}
