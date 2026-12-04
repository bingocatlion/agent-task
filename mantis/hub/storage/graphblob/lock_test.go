// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestLocalGraphLockSharesReadersAndExcludesMaintenanceAcrossProcesses(t *testing.T) {
	const namespace = "project-lock-fixture"
	if root := os.Getenv("MANTIS_TEST_GRAPH_LOCK_ROOT"); root != "" {
		peer := Local{Directory: root}
		lock, err := peer.TryLock(t.Context(), namespace, true)
		if lock != nil {
			t.Cleanup(func() { _ = lock.Close() })
		}
		if !errors.Is(err, ErrLockBusy) {
			t.Fatalf("maintenance acquired a lock held by another process: %v", err)
		}
		return
	}
	root := filepath.Join(t.TempDir(), "blobs")
	a, b := Local{Directory: root}, Local{Directory: root}
	reader, err := a.TryLock(t.Context(), namespace, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	second, err := b.TryLock(t.Context(), namespace, false)
	if err != nil {
		t.Fatalf("two graph users could not share their lock: %v", err)
	}
	t.Cleanup(func() { _ = second.Close() })
	proc := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestLocalGraphLockSharesReadersAndExcludesMaintenanceAcrossProcesses$")
	proc.Env = append(os.Environ(), "MANTIS_TEST_GRAPH_LOCK_ROOT="+root)
	if output, err := proc.CombinedOutput(); err != nil {
		t.Fatalf("cross-process check failed: %v\n%s", err, output)
	}
	if err := errors.Join(reader.Close(), second.Close()); err != nil {
		t.Fatal(err)
	}
	maintenance, err := b.TryLock(t.Context(), namespace, true)
	if err != nil {
		t.Fatalf("maintenance could not take the released lock: %v", err)
	}
	t.Cleanup(func() { _ = maintenance.Close() })
	if _, err := a.TryLock(t.Context(), namespace, false); !errors.Is(err, ErrLockBusy) {
		t.Fatalf("graph user entered concurrent maintenance: %v", err)
	}
	current, err := a.TryLock(t.Context(), "other-project", true)
	if err != nil {
		t.Fatalf("maintenance blocked another project: %v", err)
	}
	if err := current.Close(); err != nil {
		t.Fatal(err)
	}
}
