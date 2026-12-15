// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestProjectScyllaMySQLNeverLeasedScript(t *testing.T) {
	now := time.Date(2026, 12, 15, 1, 2, 3, 456000000, time.UTC)
	task := domain.RunnerTask{ID: "task", RunID: "run", NodeID: "shell", RunnerID: "runner", Provider: "terminal",
		Workspace: "runs/run/workspace", Command: "pwd", Status: domain.RunnerTaskCanceled, MaxAttempts: 1,
		Invocation: &domain.RunnerInvocation{RunID: "run", NodeID: "shell", InvocationID: "task", RequireWorkspaceIdentity: true},
		CreatedAt:  now, UpdatedAt: now, CompletedAt: &now}
	if _, err := ProjectScyllaMySQLTerminalTask(task); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*domain.RunnerTask){
		"missing workspace identity requirement": func(v *domain.RunnerTask) {
			inv := *v.Invocation
			inv.RequireWorkspaceIdentity = false
			v.Invocation = &inv
		},
		"negative":            func(v *domain.RunnerTask) { v.Attempt = -1 },
		"retry":               func(v *domain.RunnerTask) { v.MaxAttempts = 2 },
		"success":             func(v *domain.RunnerTask) { v.Status = domain.RunnerTaskSuccess },
		"cleanup":             func(v *domain.RunnerTask) { v.Action = "cleanup_run" },
		"missing command":     func(v *domain.RunnerTask) { v.Command = "" },
		"detached invocation": func(v *domain.RunnerTask) { v.ID = "other" },
		"missing invocation":  func(v *domain.RunnerTask) { v.Invocation = nil },
		"missing scope":       func(v *domain.RunnerTask) { v.RunID = "" },
		"missing receipt":     func(v *domain.RunnerTask) { v.CompletedAt = nil },
		"started":             func(v *domain.RunnerTask) { v.StartedAt = &now },
		"leased":              func(v *domain.RunnerTask) { v.LeaseUntil = &now },
		"pending":             func(v *domain.RunnerTask) { v.DesiredState = domain.RunnerTaskDesiredCancel },
		"exit":                func(v *domain.RunnerTask) { v.ExitCode = new(int) },
		"result":              func(v *domain.RunnerTask) { v.Result = "ran" },
		"error":               func(v *domain.RunnerTask) { v.Error = "failed" },
		"outputs":             func(v *domain.RunnerTask) { v.Outputs = &domain.RunnerTaskOutputs{} },
		"artifacts":           func(v *domain.RunnerTask) { v.Artifacts = map[string]string{"x": "y"} },
	} {
		changed := task
		mutate(&changed)
		if _, err := ProjectScyllaMySQLTerminalTask(changed); err == nil {
			t.Errorf("accepted invalid zero-attempt script: %s", name)
		}
	}
}
