// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func TestScyllaBoundScriptReworkTaskSnapshot(t *testing.T) {
	const runID = "run-original"
	id := fixedNativeReworkTaskPrefix + strings.Repeat("a", 64)
	task := domain.RunnerTask{ID: id, RunnerID: "runner-original", RunID: runID, NodeID: "shell", Provider: "terminal",
		Status: domain.RunnerTaskQueued, Action: domain.RunnerTaskActionReworkScript, ExpectedWorkspaceIdentity: strings.Repeat("b", 64),
		MaxAttempts: 1, Command: "printf 'rework'", Workspace: "runs/" + runID + "/workspace",
		Sandbox: &domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{ID: "native", Driver: domain.SandboxDriverNative}},
		Invocation: &domain.RunnerInvocation{RunID: runID, NodeID: "shell", InvocationID: id, RequireWorkspaceIdentity: true,
			ReportOutputs: true, ArtifactTransfer: true, HumanContext: "update the previous result"}}
	payload, err := encodeTaskInput(task)
	if err != nil {
		t.Fatal(err)
	}
	row := scyllaTaskRow{id: id, runner: task.RunnerID, run: runID, node: "shell", provider: "terminal",
		status: domain.RunnerTaskQueued, maxAttempts: 1, input: payload}
	got, err := row.task()
	if err != nil || got.Action != task.Action || got.ExpectedWorkspaceIdentity != task.ExpectedWorkspaceIdentity ||
		got.Invocation == nil || got.Invocation.HumanContext != task.Invocation.HumanContext {
		t.Fatalf("typed task authority did not retain the exact workspace and feedback: %+v %v", got, err)
	}
	for _, change := range []func(*domain.RunnerTask){
		func(task *domain.RunnerTask) { task.ExpectedWorkspaceIdentity = "" },
		func(task *domain.RunnerTask) { task.WorkspaceCleanupGeneration = 1 },
		func(task *domain.RunnerTask) { task.Workspace = "runs/another/workspace" },
		func(task *domain.RunnerTask) { task.Action = "" },
		func(task *domain.RunnerTask) { task.MaxAttempts = 2 },
	} {
		changed := task
		change(&changed)
		if _, err := encodeTaskInput(changed); !errors.Is(err, ErrRunnerTaskUnsupported) {
			t.Fatalf("task codec accepted altered rework authority: %+v %v", changed, err)
		}
	}
	if err := (&RunnerTasksRepo{}).PutRunnerTask(task); !errors.Is(err, ErrRunnerTaskUnsupported) {
		t.Fatalf("a release without native command authority accepted rework: %v", err)
	}
}
