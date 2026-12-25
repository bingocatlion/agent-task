// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/httpapi"
	"agentflow/internal/runstore/scylladb"
)

const scyllaReportRunnerFixtureBinaryEnv = scyllaMigrationFixturePrefix + "REPORT_HISTORY_RUNNER_BINARY"

func scyllaReportRunnerWorkflow() domain.WorkflowDefinition {
	return domain.WorkflowDefinition{ID: "fixture-scylla-report-runner-flow", Name: "Report Runner workflow", ProjectID: myScyllaFixtureProject,
		Version: 1, Revision: 1, Status: "published",
		SandboxSnapshot: domain.RunnerSandbox(domain.SandboxProfile{ID: "report-runner-native", Driver: domain.SandboxDriverNative}),
		Nodes:           []domain.WorkflowNode{{ID: "shell", Name: "Shell", Type: "script", Script: "printf 'hello\\n'"}}}
}

func verifyScyllaReportRunnerSettlement(t *testing.T, f mysqlScyllaHandoffFixture, password, authorization, binary string) domain.Run {
	t.Helper()
	if !filepath.IsAbs(binary) {
		t.Fatal("report settlement requires an absolute native Runner fixture binary")
	}
	t.Setenv("AGENTFLOW_RUNNER_LONG_POLL_TIMEOUT", "1s")
	if f.recommissionRunnerSession == "" {
		t.Fatal("report settlement requires the fixture Runner session to survive the return")
	}
	var witnessed []byte
	seed := func(t *testing.T, stores scyllaRunStores) domain.Run {
		return f.seedNativeHandoffWorkflow(t, stores, scyllaReportRunnerWorkflow())
	}
	run := f.runWorkerScenario(t, password, authorization, seed, func(ctx context.Context, _ scyllaRunStores, run domain.Run) {
		session, _, err := scylladb.OpenMySQLScyllaHandoffWorker(ctx, f.candidate, f.intent.RuntimeRole, password,
			f.intent.Stage.TargetIdentitySHA256, authorization)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		stores, err := openScyllaRunStores(ctx, session, f.candidate.Administrator.Keyspace)
		if err != nil {
			t.Fatal(err)
		}
		queue, err := scylladb.OpenFixedAdmissionQueue(ctx, session, f.candidate.Administrator.Keyspace)
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(httpapi.NewFixedRunnerLeaseHandler(stores.runners, stores.tasks))
		defer server.Close()
		requireReportRunnerSessionAuth(t, ctx, server.URL)

		dir := t.TempDir()
		workspace, statePath := filepath.Join(dir, "workspace"), filepath.Join(dir, "state.json")
		runnerID := run.ExecutionContext.ExecutionRunnerID
		machine, found := stores.runners.RunnerSessionByHash(f.nativeRunnerSessionHash())
		if !found || machine.ID != runnerID || machine.SessionExpiresAt == nil {
			t.Fatal("the Runner fixture has no exact authorized session")
		}
		state, err := json.Marshal(map[string]any{"runnerId": runnerID, "sessionToken": f.recommissionRunnerSession,
			"expiresAt": machine.SessionExpiresAt})
		if err != nil || os.WriteFile(statePath, state, 0o600) != nil {
			t.Fatal("could not create the private Runner state")
		}
		bootstrap := rand.Text()
		command := exec.CommandContext(ctx, binary, "-server="+server.URL, "-state="+statePath, "-workspace="+workspace,
			"-heartbeat=1s", "-long-poll=2s", "-concurrency=1", "-auto-update=false")
		command.Dir = dir
		command.Env = []string{"PATH=/usr/bin:/bin", "TMPDIR=" + dir, "AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN=" + bootstrap}
		secrets := append(slices.Clone(f.cli.secrets), password, bootstrap, f.recommissionRunnerSession)
		redact := reverseHandoffFixtureRedactor(secrets)
		process := startCutoverFixtureProcess(t, command, redact)
		awaitCutoverFixture(t, ctx, "the real Runner renewing its original HTTP session", func() bool {
			process.runningLog(t)
			current, found := stores.runners.Runner(runnerID)
			return found && current.SessionTokenHash == machine.SessionTokenHash && current.SessionExpiresAt != nil &&
				current.SessionExpiresAt.After(*machine.SessionExpiresAt)
		})
		scriptID, err := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
		if err != nil {
			t.Fatal(err)
		}
		awaitCutoverFixture(t, ctx, "report Runner script, workspace cleanup and admission release", func() bool {
			process.runningLog(t)
			if task, found := stores.tasks.RunnerTask(scriptID); found &&
				(task.Status == domain.RunnerTaskFailed || task.Status == domain.RunnerTaskCanceled) {
				t.Fatalf("real Runner did not finish the report script successfully: %s %.640s", task.Status, redact.Replace(task.Error))
			}
			witnessed = readScyllaReportRunnerSettlement(t, ctx, stores, queue, run)
			return witnessed != nil
		})
		process.stop(t)
		if _, err := os.Stat(filepath.Join(workspace, "runs", run.ID)); !os.IsNotExist(err) {
			t.Fatal("the settled Runner left the exact Run workspace on disk")
		}
		disconnected, found := stores.runners.Runner(runnerID)
		if !found || disconnected.Status != domain.RunnerStatusOffline || disconnected.SessionTokenHash != machine.SessionTokenHash ||
			disconnected.SessionExpiresAt == nil || !disconnected.SessionExpiresAt.After(*machine.SessionExpiresAt) {
			t.Fatal("the actual Runner did not renew and disconnect its original session")
		}
	})
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	cfg := f.candidate.Administrator
	cfg.Username, cfg.Password = f.candidate.Reader, f.cli.config["VERIFY_PASSWORD"]
	reader, err := scylladb.OpenConnection(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	stores, err := openScyllaRunStores(ctx, reader, cfg.Keyspace)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := scylladb.OpenFixedAdmissionQueue(ctx, reader, cfg.Keyspace)
	if err != nil {
		t.Fatal(err)
	}
	instances, err := scylladb.OpenEngineInstancesRepo(ctx, reader, cfg.Keyspace)
	if err != nil {
		t.Fatal(err)
	}
	restart := startCutoverFixtureProcess(t, f.worker(ctx, f.intent.RuntimeRole, password, authorization, "", ""),
		reverseHandoffFixtureRedactor(append(slices.Clone(f.cli.secrets), password)))
	awaitCutoverFixture(t, ctx, "the authorized Worker heartbeat after restart", func() bool {
		restart.runningLog(t)
		return instances.HasLiveWorker()
	})
	if independent := readScyllaReportRunnerSettlement(t, ctx, stores, queue, run); independent == nil || !bytes.Equal(witnessed, independent) {
		t.Fatal("the independent reader did not recover the exact settlement after Worker restart")
	}
	restart.stop(t)
	if instances.HasLiveWorker() {
		t.Fatal("restarted Worker left a live heartbeat")
	}
	t.Log("SCYLLA_REPORT_RUNNER_SETTLEMENT verified real Runner output, workspace cleanup, admission release and independent readback after Worker restart")
	return run
}

func requireReportRunnerSessionAuth(t *testing.T, ctx context.Context, base string) {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/runners/tasks/claim", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer afr_invalid_report_runner")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("report lease handler accepted an invalid session, HTTP %d", response.StatusCode)
	}
}

func readScyllaReportRunnerSettlement(t *testing.T, ctx context.Context, stores scyllaRunStores, queue *scylladb.FixedAdmissionQueue,
	original domain.Run,
) []byte {
	t.Helper()
	current, found, err := stores.runs.ReadFixedRunAdmission(ctx, original.ID)
	if err != nil || !found {
		t.Fatalf("could not read the original Run admission: %v", err)
	}
	if current.State != scylladb.FixedAdmissionReleased {
		return nil
	}
	pending, err := queue.Pending(ctx, original.ExecutionContext.ExecutionRunnerID, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		return nil
	}
	load, err := queue.Load(ctx, original.ExecutionContext.ExecutionRunnerID)
	if err != nil || load.OccupiedRuns != 0 || load.QueuedRuns != 0 {
		t.Fatalf("the settled Run did not release its Runner slot: %v", err)
	}
	run := current.Run
	node := run.Nodes["shell"]
	if run.ID != original.ID || run.ExecutionContext.ExecutionRunnerID != original.ExecutionContext.ExecutionRunnerID ||
		run.ExecutionContext.ProjectID != original.ExecutionContext.ProjectID || run.Status != "succeeded" ||
		run.WorkspaceCleanedAt.IsZero() || node == nil || node.Status != "succeeded" || strings.TrimSpace(node.Output) != "hello" {
		t.Fatal("the authorized Run did not retain the expected identity, script output and workspace cleanup")
	}
	scriptID, err := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
	if err != nil {
		t.Fatal(err)
	}
	var script, cleanup domain.RunnerTask
	for _, summary := range stores.tasks.RunnerTasks() {
		if summary.RunID != run.ID {
			continue
		}
		task, found := stores.tasks.RunnerTask(summary.ID)
		if !found || task.RunID != run.ID {
			t.Fatal("could not read the exact Runner task behind its summary")
		}
		switch {
		case task.ID == scriptID && script.ID == "":
			script = task
		case task.Action == domain.RunnerTaskActionCleanupRun && cleanup.ID == "":
			cleanup = task
		default:
			t.Fatal("the settled Run contains an unexpected task")
		}
	}
	scriptEvents := verifyScyllaReportRunnerResult(t, stores, run, script, "stdout", "hello")
	cleanupEvents := verifyScyllaReportRunnerResult(t, stores, run, cleanup, "system", "run sandbox and workspace removed")
	body, err := json.Marshal([]any{run, script, scriptEvents, cleanup, cleanupEvents})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func verifyScyllaReportRunnerResult(t *testing.T, stores scyllaRunStores, run domain.Run, task domain.RunnerTask, eventType, output string,
) []domain.RunnerTaskEvent {
	t.Helper()
	if task.ID == "" || task.RunID != run.ID || task.RunnerID != run.ExecutionContext.ExecutionRunnerID ||
		task.Attempt != 1 || task.Status != domain.RunnerTaskSuccess || task.ExitCode == nil || *task.ExitCode != 0 ||
		strings.TrimSpace(task.Result) != output {
		t.Fatalf("missing successful Runner receipt with expected %q result", eventType)
	}
	events := stores.tasks.RunnerTaskEvents(task.ID)
	if !slices.ContainsFunc(events, func(event domain.RunnerTaskEvent) bool {
		return event.Type == eventType && strings.TrimSpace(event.Data) == output
	}) {
		t.Fatalf("missing persisted Runner event %q", eventType)
	}
	return events
}
