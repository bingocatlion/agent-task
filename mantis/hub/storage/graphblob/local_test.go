// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestLocalGraphBlob_UsesOnlyItsPrivateRepositoryDirectory(t *testing.T) {
	ctx := t.Context()
	store := Local{Directory: t.TempDir()}
	digest := strings.Repeat("d", 64)
	const value = "fixture data"
	if err := store.Put(ctx, "../unrelated", digest, []byte(value)); err == nil {
		t.Fatal("put accepted a non-canonical repository ID")
	}
	if err := store.Remove(ctx, "repo", "../unrelated"); err == nil {
		t.Fatal("remove accepted a non-canonical digest")
	}
	if runtime.GOOS == "windows" {
		return // Windows symlink creation can require privileges disabled in CI.
	}
	outside := t.TempDir()
	protected := filepath.Join(outside, digest+".json")
	if err := os.WriteFile(protected, []byte(value), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(store.Directory, "repo")); err != nil {
		t.Fatal(err)
	}
	file, err := store.Open(ctx, "repo", digest)
	if err == nil {
		if err := file.Close(); err != nil {
			t.Error(err)
		}
		t.Fatal("open followed a repository symlink")
	}
	if err := store.Put(ctx, "repo", digest, []byte("replacement")); err == nil {
		t.Fatal("put followed a repository symlink")
	}
	if err := store.Remove(ctx, "repo", digest); err == nil {
		t.Fatal("remove followed a repository symlink")
	}
	data, err := os.ReadFile(protected)
	if err != nil || string(data) != value {
		t.Fatalf("an external fixture was modified: %v", err)
	}
}
