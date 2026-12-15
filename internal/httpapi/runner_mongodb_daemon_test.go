// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	executionrunner "agentflow/internal/runner"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"
)

func TestMongoRunnerDaemonTerminalAndOutput(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_RUNNER_DAEMON") != "1" {
		t.Skip("set MANTIS_EXECUTION_TEST_MONGODB_RUNNER_DAEMON=1 to start the built-in terminal Runner")
	}
	ctx, tasks, runs, projects, router := newMongoRunnerHTTPHandler(t)
	root := t.TempDir()
	// Limit discovery to the built-in providers so the fixture does not load any
	// developer-installed Agent CLI or rely on model credentials.
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Fatal("built-in terminal fixture requires sh:", err)
	}
	bin := filepath.Join(root, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(shell, filepath.Join(bin, "sh")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)

	const bootstrap = "fixture-mongo-daemon-bootstrap"
	const runID = "mongo-daemon-terminal-run"
	const taskID = "mongo-daemon-terminal-task"
	const outputPath = "result.txt"
	const resultMarker = "mongo-daemon-terminal-stdout"
	const output = "mongo-daemon-generated-output"
	t.Setenv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN", bootstrap)

	server := httptest.NewServer(router)
	defer server.Close()
	statePath := filepath.Join(root, "state.json")
	daemon, err := executionrunner.New(executionrunner.Config{
		ServerURL: server.URL, BootstrapToken: bootstrap, Name: "mongo-terminal-daemon", StatePath: statePath,
		DefaultWorkspaceRoot: filepath.Join(root, "workspace"), HeartbeatInterval: time.Second,
		LongPollTimeout: 2 * time.Second, DisableAutoUpdate: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	daemonCtx, stop := context.WithCancel(ctx)
	finished := make(chan struct{})
	var daemonErr error
	var registeredID string
	go func() {
		defer close(finished)
		daemonErr = daemon.Run(daemonCtx)
	}()
	defer func() {
		stop()
		select {
		case <-finished:
			if daemonErr != nil {
				t.Error("Runner daemon exited:", daemonErr)
			}
			if registeredID != "" {
				if registered, ok := tasks.Runner(registeredID); !ok || registered.Status != domain.RunnerStatusOffline {
					t.Error("Runner disconnect did not preserve an offline registry record in MongoDB")
				}
			}
		case <-time.After(8 * time.Second):
			t.Error("Runner daemon did not stop after cancellation")
		}
	}()

	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	waitFor := func(expected string, ready func() bool) {
		t.Helper()
		for !ready() {
			select {
			case <-finished:
				t.Fatalf("Runner daemon stopped before %s", expected)
			case <-timer.C:
				t.Fatalf("timed out waiting for Runner daemon %s", expected)
			case <-ticker.C:
			}
		}
	}
	waitFor("registration", func() bool {
		raw, err := os.ReadFile(statePath)
		if err != nil {
			return false
		}
		var state struct {
			RunnerID string `json:"runnerId"`
		}
		if err := json.Unmarshal(raw, &state); err != nil || state.RunnerID == "" {
			return false
		}
		registered, ok := tasks.Runner(state.RunnerID)
		if !ok || registered.Status != domain.RunnerStatusOnline {
			return false
		}
		registeredID = registered.ID
		return true
	})
	const responsibleUser = int64(42)
	if err := projects.PutProject(domain.Project{ID: "fixture", OwnerID: responsibleUser}); err != nil {
		t.Fatal(err)
	}
	_, created, err := runs.CreateDispatchedRun(ctx, domain.Run{
		ID: runID, WorkflowID: "fixture", Status: "running", CreatedAt: time.Now().UTC(),
		ExecutionContext: domain.TelemetryContext{
			ProjectID: "fixture", ResponsibleUserID: responsibleUser,
			ExecutionRunnerID: registeredID, ExecutionMode: "runner", ExecutionPinned: true,
		},
	}, runstore.Dispatch{ProjectID: "fixture", DispatchKey: runID, Fingerprint: "mongo-terminal-daemon"},
		executionmongo.FixedTargetSettings{PlatformRunnerIDs: []string{registeredID}})
	if err != nil || !created {
		t.Fatalf("create linked execution run: created=%v error=%v", created, err)
	}
	if err := tasks.PutRunnerTask(domain.RunnerTask{
		ID: taskID, RunnerID: registeredID, RunID: runID, NodeID: "build", Provider: "terminal", Workspace: "terminal-fixture", MaxAttempts: 1,
		Command:    "printf '%s\\n' '" + resultMarker + "'; printf '%s' '" + output + "' > " + outputPath,
		Invocation: &domain.RunnerInvocation{RunID: runID, ArtifactTransfer: true, ReportOutputs: true, OutputFiles: []string{outputPath}},
	}); err != nil {
		t.Fatal(err)
	}
	waitFor("terminal task completion", func() bool {
		task, ok := tasks.RunnerTaskControl(taskID)
		return ok && (task.Status == domain.RunnerTaskSuccess || task.Status == domain.RunnerTaskFailed ||
			task.Status == domain.RunnerTaskCanceled)
	})
	final, ok := tasks.RunnerTask(taskID)
	if !ok || final.Status != domain.RunnerTaskSuccess || final.ExitCode == nil || *final.ExitCode != 0 ||
		final.CompletedAt == nil || final.Attempt != 1 || !strings.Contains(final.Result, resultMarker) || final.Outputs == nil {
		t.Fatalf("unexpected Runner terminal receipt: status=%q attempt=%d error=%q", final.Status, final.Attempt, final.Error)
	}
	if !slices.ContainsFunc(tasks.RunnerTaskEvents(taskID), func(event domain.RunnerTaskEvent) bool {
		return strings.Contains(event.Data, resultMarker)
	}) {
		t.Fatal("Runner terminal output did not reach the MongoDB event timeline")
	}
	blob := final.Outputs.FileBlobs[outputPath]
	outputDigest := sha256.Sum256([]byte(output))
	if blob.ID != domain.RunnerOutputBlobID(taskID, outputPath, final.Attempt) ||
		blob.Size != int64(len(output)) || blob.SHA256 != hex.EncodeToString(outputDigest[:]) {
		t.Fatal("Runner completion did not retain its uploaded output reference")
	}
	_, body, err := runs.OpenArtifactBlob(ctx, runID, blob.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	if content, err := io.ReadAll(body); err != nil || string(content) != output {
		t.Fatalf("Runner-generated artifact mismatch: bytes=%d error=%v", len(content), err)
	}
}
