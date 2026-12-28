// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"bytes"
	"encoding/json"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

// The source archive has already proved the no-workspace release. Only an
// initial script cancelled before its first lease can have attempt zero.
func neverLeasedScyllaScript(task domain.RunnerTask) bool {
	inv := task.Invocation
	return task.Attempt == 0 && task.MaxAttempts == 1 && task.Status == domain.RunnerTaskCanceled &&
		task.Action == "" && task.Command != "" && task.NodeID != "" && task.Workspace == "runs/"+task.RunID+"/workspace" &&
		task.ExpectedWorkspaceIdentity == "" && task.WorkspaceCleanupGeneration == 0 &&
		inv != nil && inv.RequireWorkspaceIdentity && inv.RunID == task.RunID && inv.NodeID == task.NodeID && inv.InvocationID == task.ID &&
		task.StartedAt == nil && task.DesiredState == "" && task.ExitCode == nil &&
		task.Result == "" && task.Error == "" && task.Outputs == nil && len(task.Artifacts) == 0
}

// ProjectScyllaMySQLTerminalTask maps a proved terminal task through the
// regular SQL Runner payload codec without generating new times or leases.
func ProjectScyllaMySQLTerminalTask(task domain.RunnerTask) (executionstorage.MySQLReverseStageRow, error) {
	var zero executionstorage.MySQLReverseStageRow
	if task.ID == "" || task.RunID == "" || task.RunnerID == "" || task.Provider != "terminal" ||
		task.Status != domain.RunnerTaskSuccess && task.Status != domain.RunnerTaskFailed && task.Status != domain.RunnerTaskCanceled ||
		task.LeaseOwner != "" || task.LeaseUntil != nil || task.Attempt < 1 && !neverLeasedScyllaScript(task) || task.Attempt > task.MaxAttempts ||
		task.CreatedAt.IsZero() || task.UpdatedAt.Before(task.CreatedAt) || task.CompletedAt == nil || task.CompletedAt.Before(task.CreatedAt) ||
		task.UpdatedAt.Before(*task.CompletedAt) ||
		task.StartedAt != nil && (task.StartedAt.Before(task.CreatedAt) || task.StartedAt.After(*task.CompletedAt)) {
		return zero, errors.New("ScyllaDB Runner history found an unrepresentable terminal task")
	}
	payload := runnerTaskPayloadBytes(task)
	created, updated := task.CreatedAt.UTC(), task.UpdatedAt.UTC()
	projected := runnerTaskFromRow(runnerTaskRow{
		ID: task.ID, RunnerID: task.RunnerID, Provider: task.Provider, Status: task.Status,
		DesiredState: task.DesiredState, Attempt: task.Attempt, MaxAttempts: task.MaxAttempts,
		Created: &created, Updated: &updated, Payload: payload,
	})
	want, err := json.Marshal(task)
	if err != nil {
		return zero, err
	}
	got, err := json.Marshal(projected)
	if err != nil || !bytes.Equal(want, got) {
		return zero, errors.New("ScyllaDB Runner history task differs after the ordinary SQL payload read")
	}
	return executionstorage.NewScyllaMySQLRunnerHistoryRow("runner_tasks", map[string]any{
		"id": task.ID, "runner_id": task.RunnerID, "provider": task.Provider, "status": task.Status,
		"lease_owner": "", "lease_until": nil, "desired_state": task.DesiredState,
		"attempt": int64(task.Attempt), "max_attempts": int64(task.MaxAttempts), "payload": json.RawMessage(payload),
		"created_at": created, "updated_at": updated,
	})
}

// ProjectScyllaMySQLDormantRunner projects the exact public profile and
// original clocks with inactive status and without a reusable session.
func ProjectScyllaMySQLDormantRunner(runner domain.Runner) (executionstorage.MySQLReverseStageRow, error) {
	var zero executionstorage.MySQLReverseStageRow
	if runner.ID == "" || runner.Status != domain.RunnerStatusOffline || runner.OwnerUserID <= 0 || runner.MaxConcurrency < 1 ||
		runner.RunLimit < 0 || runner.SessionTokenHash != "" || runner.SessionExpiresAt != nil ||
		runner.CreatedAt.IsZero() || runner.UpdatedAt.Before(runner.CreatedAt) {
		return zero, errors.New("ScyllaDB Runner history found an unrepresentable dormant Runner")
	}
	labels, err := json.Marshal(runner.Labels)
	if err != nil {
		return zero, err
	}
	models, err := json.Marshal(runner.LoginModels)
	if err != nil {
		return zero, err
	}
	runtimes, err := json.Marshal(runner.Runtimes)
	if err != nil {
		return zero, err
	}
	shares, err := json.Marshal(runner.SharedProjectIDs)
	if err != nil {
		return zero, err
	}
	var lastSeen any
	if runner.LastSeenAt != nil {
		lastSeen = runner.LastSeenAt.UTC()
	}
	return executionstorage.NewScyllaMySQLRunnerHistoryRow("runners", map[string]any{
		"id": runner.ID, "name": runner.Name, "status": runner.Status, "os": runner.OS, "arch": runner.Arch,
		"runner_version": runner.RunnerVersion, "native_sandbox_available": runner.NativeSandboxAvailable,
		"labels": json.RawMessage(labels), "max_concurrency": int64(runner.MaxConcurrency), "run_limit": int64(runner.RunLimit),
		"owner_user_id": runner.OwnerUserID, "shared_project_ids": json.RawMessage(shares), "login_model_catalogs": json.RawMessage(models),
		"session_token_hash": "", "session_expires_at": nil, "runtimes": json.RawMessage(runtimes), "last_seen_at": lastSeen,
		"created_at": runner.CreatedAt.UTC(), "updated_at": runner.UpdatedAt.UTC(), "allow_privileged_sandbox": runner.AllowPrivilegedSandbox,
	})
}

func ProjectScyllaMySQLRunnerEvent(taskID string, event domain.RunnerTaskEvent) (executionstorage.MySQLReverseStageRow, error) {
	if taskID == "" || event.Seq <= 0 || len(event.Type) > 64 || event.Ts.IsZero() {
		return executionstorage.MySQLReverseStageRow{}, errors.New("ScyllaDB Runner history found an invalid sparse event")
	}
	instant := event.Ts.UTC()
	return executionstorage.NewScyllaMySQLRunnerHistoryRow("runner_task_events", map[string]any{
		"task_id": taskID, "seq": event.Seq, "type": event.Type, "data": event.Data,
		"ts": instant.Truncate(time.Microsecond), "ts_exact_utc": instant.Format(time.RFC3339Nano),
	})
}
