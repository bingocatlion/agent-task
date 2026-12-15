// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore/scylladb"
)

func TestScyllaExecutionNativeRunnerRemovesOriginalRunWorkspace(t *testing.T) {
	binary := scyllaNativeRunnerBinary(t)
	f := newScyllaRunnerHTTPFixture(t)
	process, runnerID := startScyllaNativeRunner(t, f, binary)
	f.grantRunnerProject(t, runnerID)
	const marker = "fixture-cleanup-marker.txt"
	const content = "original-run-workspace"
	const definitionID = "scylla-native-cleanup-workflow"
	definition := domain.WorkflowDefinition{ID: definitionID, ProjectID: scyllaRunnerProjectID,
		Nodes: []domain.WorkflowNode{{ID: "shell", Type: "script"}}}
	sandbox := &domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{Driver: domain.SandboxDriverNative}}
	task := f.prepareTerminal(t, runnerID, "native-cleanup", "printf '%s' '"+content+"' > "+marker, "", definition, sandbox)
	rel := "runs/" + task.RunID
	task.Workspace = rel + "/workspace"
	if err := f.tasks.PutRunnerTask(task); err != nil {
		t.Fatal(err)
	}
	awaitMongoWorkbench(t, f.ctx, "real Runner prepared its original workspace", func() bool {
		process.requireRunning(t)
		result, ok := f.tasks.RunnerTask(task.ID)
		if ok && (result.Status == domain.RunnerTaskFailed || result.Status == domain.RunnerTaskCanceled) {
			t.Fatalf("workspace write did not succeed: %s", result.Error)
		}
		return ok && result.Status == domain.RunnerTaskSuccess
	})
	workspaceRoot := filepath.Join(filepath.Dir(process.logPath), "workspace")
	runRoot := filepath.Join(workspaceRoot, filepath.FromSlash(rel))
	if body, err := os.ReadFile(filepath.Join(runRoot, "workspace", marker)); err != nil || string(body) != content {
		t.Fatalf("actual native Runner file missing from original run path: %v", err)
	}
	unrelated := filepath.Join(workspaceRoot, "runs", "other-workspace", "untouched.txt")
	if err := os.MkdirAll(filepath.Dir(unrelated), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(unrelated, []byte("outside-this-run"), 0o600); err != nil {
		t.Fatal(err)
	}

	cleanup := domain.RunnerTask{ID: "rt-cleanup-" + task.RunID,
		RunID: task.RunID, RunnerID: runnerID, Provider: "terminal",
		Action: domain.RunnerTaskActionCleanupRun, Workspace: rel, MaxAttempts: 3, Sandbox: sandbox}
	if err := f.tasks.PutRunnerTask(cleanup); !errors.Is(err, scylladb.ErrRunnerTaskUnsupported) {
		t.Fatalf("cleanup was allowed before the original run became terminal: %v", err)
	}
	const owner = "fixture-terminal-state-publisher"
	if err := f.runs.TryAcquireRunLease(task.RunID, owner, 0, 20*time.Second); err != nil {
		t.Fatal(err)
	}
	run, exists := f.runs.RunState(task.RunID)
	if !exists {
		t.Fatal("original run authority disappeared")
	}
	run.Status = "succeeded"
	run.Nodes[task.NodeID].Status = "succeeded"
	if err := f.runs.PutRun(run); err != nil {
		t.Fatal(err)
	}
	if err := f.runs.ReleaseRunLease(run.ID, owner, run.Generation); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		change func(*domain.RunnerTask)
	}{
		{"wrong-target", func(task *domain.RunnerTask) { task.RunnerID = "another-runner" }},
		{"run-child", func(task *domain.RunnerTask) { task.Workspace += "/workspace" }},
		{"traversal", func(task *domain.RunnerTask) { task.Workspace += "/../another-run" }},
		{"malformed-run-id", func(task *domain.RunnerTask) { task.RunID = "not-a-canonical-run" }},
		{"extra-command", func(task *domain.RunnerTask) { task.Command = "printf unexpected" }},
		{"extra-invocation", func(task *domain.RunnerTask) { task.Invocation = &domain.RunnerInvocation{} }},
		{"unexpected-secret", func(task *domain.RunnerTask) {
			task.ProjectCredentialEnv = map[string]string{"FIXTURE_SECRET": "synthetic-only"}
		}},
		{"unsupported-action", func(task *domain.RunnerTask) { task.Action = domain.RunnerTaskActionArchivePreview }},
	} {
		t.Run(test.name, func(t *testing.T) {
			invalid := cleanup
			invalid.ID += "-" + test.name
			test.change(&invalid)
			if err := f.tasks.PutRunnerTask(invalid); !errors.Is(err, scylladb.ErrRunnerTaskUnsupported) {
				t.Fatalf("invalid cleanup reached the task queue: %v", err)
			}
			if _, found := f.tasks.RunnerTask(invalid.ID); found {
				t.Fatal("invalid cleanup wrote an authoritative task")
			}
		})
	}
	if _, err := os.Stat(filepath.Join(runRoot, "workspace", marker)); err != nil {
		t.Fatalf("invalid cleanup attempts changed the original workspace: %v", err)
	}
	if err := f.tasks.PutRunnerTask(cleanup); err != nil {
		t.Fatal(err)
	}
	var confirmed domain.RunnerTask
	awaitMongoWorkbench(t, f.ctx, "actual cleanup receipt from native Runner", func() bool {
		process.requireRunning(t)
		var found bool
		confirmed, found = f.tasks.RunnerTask(cleanup.ID)
		if found && confirmed.Status == domain.RunnerTaskFailed {
			t.Fatalf("native Runner cleanup failed: %s", confirmed.Error)
		}
		return found && confirmed.Status == domain.RunnerTaskSuccess
	})
	if confirmed.RunID != task.RunID || confirmed.RunnerID != runnerID || confirmed.Action != cleanup.Action ||
		confirmed.Workspace != rel || confirmed.Attempt != 1 || confirmed.CompletedAt == nil || confirmed.LeaseOwner != "" ||
		confirmed.ExitCode == nil || *confirmed.ExitCode != 0 || !strings.Contains(confirmed.Result, "workspace removed") ||
		confirmed.Invocation != nil || confirmed.Sandbox != nil || confirmed.Command != "" {
		t.Fatal("ScyllaDB did not preserve the actual scoped cleanup result")
	}
	if _, err := os.Stat(runRoot); !os.IsNotExist(err) {
		t.Fatalf("original Runner workspace remained after successful cleanup: %v", err)
	}
	if body, err := os.ReadFile(unrelated); err != nil || string(body) != "outside-this-run" {
		t.Fatalf("cleanup reached beyond its original run directory: %v", err)
	}
	if !slices.ContainsFunc(f.tasks.RunnerTaskEvents(cleanup.ID), func(event domain.RunnerTaskEvent) bool {
		return event.Type == "system" && strings.Contains(event.Data, "workspace removed")
	}) {
		t.Fatal("actual Runner cleanup event was missing from the attempt history")
	}
	if err := f.tasks.PutRunnerTask(cleanup); err != nil {
		t.Fatalf("scoped terminal cleanup was not replayable: %v", err)
	}
	if unchanged, found := f.tasks.RunnerTask(cleanup.ID); !found || unchanged.Attempt != confirmed.Attempt ||
		unchanged.CompletedAt == nil || !unchanged.CompletedAt.Equal(*confirmed.CompletedAt) {
		t.Fatal("replayed cleanup changed its original terminal receipt")
	}
}
