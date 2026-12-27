//go:build darwin || linux

// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"agentflow/internal/domain"
)

func TestFamilyScriptRunsInBoundRootWorkspace(t *testing.T) {
	root := t.TempDir()
	const rootRun = "run-sc-family-root"
	const childRun = "run-sop-family-child"
	identity, err := bindRunnerWorkspace(root, rootRun)
	if err != nil {
		t.Fatal(err)
	}
	workspace := filepath.Join(root, "runs", rootRun, boundWorkspaceChild)
	if err := os.WriteFile(filepath.Join(workspace, "root-input"), []byte("from the root workspace"), 0o600); err != nil {
		t.Fatal(err)
	}
	var started atomic.Int32
	id := domain.RunnerFamilyScriptTaskPrefix + strings.Repeat("a", 64)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/runners/tasks/"+id+"/start" {
			started.Add(1)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	d := Daemon{cfg: Config{DefaultWorkspaceRoot: root}, client: NewClient(server.URL)}
	task := domain.RunnerTask{ID: id, RunID: childRun, NodeID: "shell", Provider: "terminal", Attempt: 1,
		Workspace: "runs/" + rootRun + "/workspace", Command: "cat root-input > child-output",
		Sandbox: &domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{
			ID: "family-test-sandbox", Name: "Family workspace", Driver: domain.SandboxDriverNative,
		}},
		Invocation: &domain.RunnerInvocation{RunID: childRun, NodeID: "shell", InvocationID: id, WorkspaceRunID: rootRun,
			RequireWorkspaceIdentity: true, ReportOutputs: true, OutputFiles: []string{"child-output"}},
	}
	ctx := withRunnerTaskAttempt(t.Context(), task.Attempt)
	result := d.executeTerminal(ctx, task)
	if result.status != domain.RunnerTaskSuccess || result.workspaceIdentity != identity || started.Load() != 1 ||
		result.outputs == nil || result.outputs.Files["child-output"] != "from the root workspace" {
		t.Fatalf("child script did not execute in the bound root and return its output: %+v", result)
	}
	if _, err := os.Stat(filepath.Join(root, "runs", childRun)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("child script created a separate workspace: %v", err)
	}
	if d.taskGateKey(task) != rootRun {
		t.Fatal("child script did not select the same workspace gate as its root")
	}

	for _, check := range []struct {
		name string
		edit func(*domain.RunnerTask)
	}{
		{"wrong-root-path", func(bad *domain.RunnerTask) { bad.Workspace = "runs/another/workspace" }},
		{"root-traversal", func(bad *domain.RunnerTask) { bad.Invocation.WorkspaceRunID = "../outside" }},
		{"missing-root", func(bad *domain.RunnerTask) {
			bad.Invocation.WorkspaceRunID = ""
			bad.Workspace = "runs/" + childRun + "/workspace"
		}},
		{"ordinary-task", func(bad *domain.RunnerTask) { bad.ID = "ordinary-script" }},
	} {
		t.Run(check.name, func(t *testing.T) {
			bad, invocation := task, *task.Invocation
			bad.Invocation = &invocation
			check.edit(&bad)
			if result := d.executeTerminal(ctx, bad); result.status != domain.RunnerTaskFailed ||
				!strings.Contains(result.errMsg, errBoundWorkspaceIdentity.Error()) {
				t.Fatalf("invalid binding reached execution: %+v", result)
			}
		})
	}
	if started.Load() != 1 {
		t.Fatal("an invalid family task reached the start endpoint")
	}
}
