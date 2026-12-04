//go:build darwin || linux || freebsd || openbsd || netbsd || dragonfly

// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Rewriting a reserved object can preserve its inode, length and mtime.
func TestLocalRetentionPreservesRewrittenCandidate(t *testing.T) {
	ctx := t.Context()
	store := Local{Directory: filepath.Join(t.TempDir(), "objects")}
	const repo = "repo"
	digest := strings.Repeat("a", 64)
	path := filepath.Join(store.Directory, repo, digest+".json")
	if err := store.Put(ctx, repo, digest, []byte("original")); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	listed, err := store.List(ctx, repo)
	if err != nil || len(listed) != 1 {
		t.Fatalf("list returned %d candidates: %v", len(listed), err)
	}
	// Let the filesystem clock advance before modifying the same inode.
	time.Sleep(20 * time.Millisecond)
	if err := os.WriteFile(path, []byte("replaced"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	changed, err := store.List(ctx, repo)
	if err != nil || len(changed) != 1 {
		t.Fatalf("list returned %d rewritten candidates: %v", len(changed), err)
	}
	if listed[0].(IdentifiedJournalCandidate).RetentionIdentity() == changed[0].(IdentifiedJournalCandidate).RetentionIdentity() {
		t.Fatal("a file rewritten at the same location kept its retention identity")
	}
	if removed, err := store.RemoveCandidate(ctx, repo, listed[0]); err != nil || removed {
		t.Fatalf("stale candidate removed the rewritten object: %v, %v", removed, err)
	}
}
