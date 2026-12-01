// SPDX-License-Identifier: GPL-3.0-only
package web

import (
	"os/exec"
	"testing"
)

func TestExecutionEntryPreservesOldBookmarks(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	out, err := exec.Command(node, "execution_entry_test.js").CombinedOutput()
	if err != nil {
		t.Fatalf("execution entry routing: %v\n%s", err, out)
	}
}
