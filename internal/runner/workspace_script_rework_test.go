//go:build darwin || linux

// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func TestBoundScriptReworkPreservesOriginalWorkspaceAndRejectsReplacement(t *testing.T) {
	root, target, identity := boundWorkspaceFixture(t)
	workspace := filepath.Join(target, boundWorkspaceChild)
	external := filepath.Join(t.TempDir(), "untouched")
	if err := os.WriteFile(external, []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	contextPath := filepath.Join(workspace, "human-context.md")
	if err := os.Symlink(external, contextPath); err != nil {
		t.Fatal(err)
	}
	task := domain.RunnerTask{ID: "return-task", RunID: "run-one", NodeID: "shell", Provider: "terminal",
		Action: domain.RunnerTaskActionReworkScript, ExpectedWorkspaceIdentity: identity,
		Workspace: "runs/run-one/workspace", Command: "touch ran-in-replacement",
		Sandbox:    &domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{Driver: domain.SandboxDriverNative}},
		Invocation: &domain.RunnerInvocation{RunID: "run-one", NodeID: "shell", RequireWorkspaceIdentity: true, HumanContext: "retain the previous output"}}
	if err := writeBoundRunnerReworkContext(root, task); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(external); err != nil || string(data) != "outside" {
		t.Fatalf("feedback wrote through an old workspace symlink: %q %v", data, err)
	}
	if data, err := os.ReadFile(contextPath); err != nil || !strings.Contains(string(data), task.Invocation.HumanContext) {
		t.Fatalf("feedback did not replace the original workspace entry: %q %v", data, err)
	}

	if err := os.Rename(target, target+"-original"); err != nil {
		t.Fatal(err)
	}
	d := Daemon{cfg: Config{DefaultWorkspaceRoot: root}}
	requireRefusal := func() {
		t.Helper()
		got := d.executeTerminal(context.Background(), task)
		if got.status != domain.RunnerTaskFailed || !strings.Contains(got.errMsg, errBoundWorkspaceIdentity.Error()) {
			t.Fatalf("rework reached the shell with an unproved workspace: %+v", got)
		}
	}
	requireRefusal()
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rework recreated the missing workspace: %v", err)
	}

	replacement, err := bindRunnerWorkspace(root, task.RunID)
	if err != nil || replacement == identity {
		t.Fatalf("fixture could not establish a separate replacement workspace: %v", err)
	}
	requireRefusal()
	for _, name := range []string{"ran-in-replacement", "human-context.md"} {
		if _, err := os.Lstat(filepath.Join(workspace, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("rework touched a replacement workspace: %s %v", name, err)
		}
	}
}
