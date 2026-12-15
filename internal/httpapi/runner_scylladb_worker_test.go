// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/scyllaworker"

	"github.com/gocql/gocql"
)

const scyllaWorkerFixtureTTL = 4 * time.Second

type scyllaWorkerFixtureCommand struct {
	Keyspace string
	Mode     string
	Ticket   scylladb.FixedAdmissionTicket
	Guard    scylladb.WorkerClaimGuard
}

type scyllaWorkerChild struct {
	command *exec.Cmd
	log     string
	done    chan struct{}
	err     error
}

func startScyllaWorkerChild(t *testing.T, ctx context.Context, command scyllaWorkerFixtureCommand) *scyllaWorkerChild {
	t.Helper()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	log := filepath.Join(t.TempDir(), command.Mode+".log")
	output, err := os.Create(log)
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestScyllaNativeWorkerChild$", "-test.v")
	cmd.Env = executionBinaryTestEnv("MANTIS_SCYLLA_WORKER_CHILD="+string(payload),
		"MANTIS_EXECUTION_TEST_SCYLLADB_HOST="+os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_HOST"),
		"MANTIS_EXECUTION_TEST_SCYLLADB_PORT="+os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_PORT"),
		"MANTIS_EXECUTION_TEST_SCYLLADB_DATACENTER="+os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_DATACENTER"))
	cmd.Stdout, cmd.Stderr = output, output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	child := &scyllaWorkerChild{command: cmd, log: log, done: make(chan struct{})}
	go func() {
		child.err = cmd.Wait()
		close(child.done)
	}()
	t.Cleanup(func() {
		select {
		case <-child.done:
		default:
			_ = cmd.Process.Kill()
			<-child.done
		}
		if t.Failed() {
			log, _ := os.ReadFile(child.log)
			t.Logf("Worker PID %d, %s: %v\n%s", cmd.Process.Pid, command.Mode, child.err, log)
		}
	})
	return child
}

func TestScyllaNativeWorkerChild(t *testing.T) {
	payload := os.Getenv("MANTIS_SCYLLA_WORKER_CHILD")
	if payload == "" {
		t.Skip("launched by the ScyllaDB Worker process acceptance test")
	}
	var command scyllaWorkerFixtureCommand
	if err := json.Unmarshal([]byte(payload), &command); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	port, err := strconv.Atoi(os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	session, err := scylladb.OpenConnection(ctx, scylladb.ConnectionConfig{
		Hosts: []string{os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_HOST")}, Port: port,
		DataCenter: os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_DATACENTER"), Keyspace: command.Keyspace, Development: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	accounts, err := scylladb.OpenAccountsRepo(ctx, session, command.Keyspace)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := scylladb.OpenProjectsRepo(ctx, session, command.Keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := scylladb.OpenRunnersRepo(ctx, session, command.Keyspace, accounts, projects)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := scylladb.OpenRunsRepo(ctx, session, command.Keyspace)
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := scylladb.OpenRunnerTasksRepo(ctx, session, command.Keyspace, runners)
	if err != nil {
		t.Fatal(err)
	}
	artifacts, err := scylladb.OpenArtifactsRepo(ctx, session, command.Keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if runScyllaCleanupV12WorkerChild(t, ctx, command, session, runs, runners, tasks) {
		return
	}
	worker := scyllaworker.NativeScript{Runs: runs, Tasks: tasks, Artifacts: artifacts}
	var lease scylladb.FixedWorkerLease
	switch command.Mode {
	case "first-running", "first-receipt":
		admission, err := scylladb.OpenFixedAdmissionCoordinator(ctx, session, command.Keyspace, runs, runners)
		if err != nil {
			t.Fatal(err)
		}
		claims, err := scylladb.OpenFixedWorkerClaims(admission)
		if err != nil {
			t.Fatal(err)
		}
		claim, err := claims.Claim(ctx, command.Ticket, "fixture-worker-a", command.Guard, 12*time.Second, scyllaWorkerFixtureTTL)
		if err != nil {
			t.Fatal(err)
		}
		lease, err = runs.ValidateCurrentFixedWorkerLease(ctx, scylladb.FixedWorkerLeaseFence{
			FirstClaim: claim.Guard, WorkerID: claim.WorkerID, Generation: claim.Generation,
		})
		if err != nil {
			t.Fatal(err)
		}
	case "takeover":
		op := scyllaWorkerOperation(t)
		awaitMongoWorkbench(t, ctx, "expired Worker lease", func() bool {
			lease, err = runs.TakeoverFixedWorkerLease(ctx, command.Guard, 1, "fixture-worker-b", scyllaWorkerFixtureTTL, op)
			if err == nil {
				return true
			}
			if !errors.Is(err, runstore.ErrRunLeaseHeld) {
				t.Fatal(err)
			}
			return false
		})
	default:
		t.Fatalf("unknown Worker process mode %q", command.Mode)
	}
	t.Logf("Worker PID %d owns run %s generation %d, lease %s", os.Getpid(), command.Guard.RunID, lease.Fence.Generation, lease.Until)
	if command.Mode == "first-receipt" {
		intent, err := worker.Dispatch(ctx, lease.Fence)
		if err != nil {
			t.Fatal(err)
		}
		awaitMongoWorkbench(t, ctx, "persisted Runner receipt before Worker commit", func() bool {
			result, found := tasks.RunnerTask(intent.Task.ID)
			return found && result.Status == domain.RunnerTaskSuccess
		})
		t.Log("Runner receipt persisted before Worker commit")
		<-ctx.Done()
		t.Fatal("parent did not terminate the Worker at the receipt boundary")
	}
	run, err := worker.Execute(ctx, lease, scyllaWorkerFixtureTTL)
	if err != nil || run.Status != "succeeded" || run.ID != command.Guard.RunID {
		t.Fatalf("reconcile run %s (%s): %v", run.ID, run.Status, err)
	}
	replayed, err := worker.Execute(ctx, lease, scyllaWorkerFixtureTTL)
	if err != nil || replayed.ID != run.ID || replayed.Revision != run.Revision || replayed.Generation != run.Generation {
		t.Fatalf("replay the committed Worker operation: run=%s revision=%d generation=%d err=%v",
			replayed.ID, replayed.Revision, replayed.Generation, err)
	}
}

func scyllaWorkerOperation(t *testing.T) gocql.UUID {
	t.Helper()
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	return op
}

func TestScyllaExecutionNativeWorkerProcessTakeover(t *testing.T) {
	binary := scyllaNativeRunnerBinary(t)
	for _, mode := range []string{"first-running", "first-receipt"} {
		t.Run(mode, func(t *testing.T) {
			f := newScyllaRunnerHTTPFixture(t)
			runner, runnerID := startScyllaNativeRunner(t, f, binary)
			f.grantRunnerProject(t, runnerID)
			admission, err := scylladb.OpenFixedAdmissionCoordinator(f.ctx, f.writer, f.keyspace, f.runs, f.runners)
			if err != nil {
				t.Fatal(err)
			}
			const output = "result.txt"
			const result = "receipt-from-one-real-shell"
			script := "printf 'once\\n' >> start-count\n"
			if mode == "first-running" {
				script += "while [ ! -f release-marker ]; do /bin/sleep 0.05; done\n"
			}
			script += "printf '%s' '" + result + "'\nprintf '%s' '" + result + "' > " + output
			workflow := domain.WorkflowDefinition{ID: "worker-takeover-flow", ProjectID: scyllaRunnerProjectID,
				SandboxSnapshot: domain.RunnerSandbox(domain.SandboxProfile{ID: "worker-native", Name: "Worker native", Driver: domain.SandboxDriverNative}),
				Nodes: []domain.WorkflowNode{{ID: "shell", Name: "Shell", Type: "script", Script: script,
					ArtifactOutputs: []domain.ArtifactContract{{Name: output, Path: output, Required: true}}}}}
			proposed := domain.Run{WorkflowID: workflow.ID, WorkflowSnapshot: workflow, Status: "queued",
				ExecutionContext: domain.TelemetryContext{ProjectID: scyllaRunnerProjectID, ResponsibleUserID: f.ownerID,
					ExecutionMode: domain.ExecutionModeRunner, ExecutionRunnerID: runnerID, ExecutionPinned: true,
					RunnerWorkspaceLayout: domain.RunnerWorkspaceLayoutShared},
				Nodes: map[string]*domain.NodeRun{"shell": {NodeID: "shell", Status: "pending"}}}
			run, created, err := admission.Submit(f.ctx, proposed, runstore.Dispatch{
				ProjectID: scyllaRunnerProjectID, DispatchKey: mode, Fingerprint: strings.Repeat("e", 64),
			})
			if err != nil || !created {
				t.Fatalf("submit %s: %v", mode, err)
			}
			changes, err := admission.PromoteRunner(f.ctx, runnerID)
			if err != nil || !slices.Equal(changes.Promoted, []string{run.ID}) {
				t.Fatalf("promote original run %s: %+v %v", run.ID, changes, err)
			}
			claims, err := scylladb.OpenFixedWorkerClaims(admission)
			if err != nil {
				t.Fatal(err)
			}
			tickets, _, err := claims.ListHeld(f.ctx, runnerID, 0, 2)
			if err != nil || len(tickets) != 1 || tickets[0].RunID != run.ID {
				t.Fatalf("Worker discovery did not return original reservation: %+v %v", tickets, err)
			}
			guard := scylladb.WorkerClaimGuard{RunID: run.ID, Epoch: 1, OperationID: scyllaWorkerOperation(t)}
			command := scyllaWorkerFixtureCommand{Keyspace: f.keyspace, Mode: mode, Ticket: tickets[0], Guard: guard}
			original := startScyllaWorkerChild(t, f.ctx, command)
			workspace := filepath.Join(filepath.Dir(runner.logPath), "workspace", "runs", run.ID, "workspace")
			startCount := filepath.Join(workspace, "start-count")
			taskID, err := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
			if err != nil {
				t.Fatal(err)
			}
			var before scylladb.FixedWorkerLease
			var originalTask domain.RunnerTask
			awaitMongoWorkbench(t, f.ctx, "native Runner started the exact task", func() bool {
				runner.requireRunning(t)
				body, err := os.ReadFile(startCount)
				if err != nil || string(body) != "once\n" {
					return false
				}
				var found bool
				before, found, err = f.runs.ReadFixedWorkerLease(f.ctx, guard)
				if err != nil || !found || before.Fence.Generation != 1 {
					return false
				}
				originalTask, found = f.tasks.RunnerTask(taskID)
				if !found {
					return false
				}
				if mode == "first-receipt" {
					log, _ := os.ReadFile(original.log)
					return originalTask.Status == domain.RunnerTaskSuccess && strings.Contains(string(log), "Runner receipt persisted before Worker commit")
				}
				return originalTask.Status == domain.RunnerTaskRunning
			})
			if mode == "first-running" {
				awaitMongoWorkbench(t, f.ctx, "first Worker renewed while Runner was active", func() bool {
					renewed, found, err := f.runs.ReadFixedWorkerLease(f.ctx, guard)
					return err == nil && found && renewed.Live && renewed.Fence == before.Fence && renewed.Until.After(before.Until)
				})
			}
			if err := original.command.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			<-original.done
			if original.err == nil {
				t.Fatal("first Worker exited successfully instead of being terminated")
			}
			command.Mode = "takeover"
			successor := startScyllaWorkerChild(t, f.ctx, command)
			if mode == "first-running" {
				awaitMongoWorkbench(t, f.ctx, "generation two owned the original run", func() bool {
					next, found, err := f.runs.ReadFixedWorkerLease(f.ctx, guard)
					return err == nil && found && next.Live && next.Fence.Generation == 2 &&
						next.Fence.WorkerID == "fixture-worker-b" && next.Ticket == tickets[0]
				})
				if err := os.WriteFile(filepath.Join(workspace, "release-marker"), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-successor.done:
				if successor.err != nil {
					t.Fatalf("successor Worker did not reconcile the original task: %v", successor.err)
				}
			case <-f.ctx.Done():
				t.Fatal(f.ctx.Err())
			}
			verifyScyllaWorkerTakeover(t, f, before.Fence, originalTask, startCount, output, result)
			t.Logf("Worker PID %d -> %d, run %s, original Runner task %s attempt %d", original.command.Process.Pid,
				successor.command.Process.Pid, run.ID, taskID, originalTask.Attempt)
		})
	}
}

func verifyScyllaWorkerTakeover(t *testing.T, f *scyllaRunnerHTTPFixture, stale scylladb.FixedWorkerLeaseFence,
	original domain.RunnerTask, startCount, output, result string,
) {
	t.Helper()
	committed, found, err := f.runs.ReadFixedNativeScript(f.ctx, original.RunID)
	if err != nil || !found || !committed.Completed || committed.Task.ID != original.ID ||
		committed.RunnerAttempt != 1 || committed.EventCursor < 1 || committed.NodeAttempt != 1 {
		t.Fatalf("original intent or receipt changed during takeover: %+v %v", committed, err)
	}
	run, found := f.runs.RunState(original.RunID)
	if !found || run.Status != "succeeded" || run.Generation != 2 || run.Nodes["shell"] == nil ||
		run.Nodes["shell"].Attempt != 1 || !strings.Contains(run.Nodes["shell"].Output, result) {
		t.Fatalf("original run did not reflect the Runner receipt: %+v", run)
	}
	finished, found := f.tasks.RunnerTask(original.ID)
	if !found || finished.Status != domain.RunnerTaskSuccess || finished.Attempt != original.Attempt ||
		finished.Outputs == nil || !slices.ContainsFunc(f.tasks.RunnerTaskEvents(original.ID), func(event domain.RunnerTaskEvent) bool {
		return strings.Contains(event.Data, result)
	}) {
		t.Fatalf("original Runner task result or events missing: %+v", finished)
	}
	body, err := os.ReadFile(startCount)
	if err != nil || string(body) != "once\n" {
		t.Fatalf("the Runner spawned its shell more than once: %q %v", body, err)
	}
	blob := finished.Outputs.FileBlobs[output]
	if blob.ID != domain.RunnerOutputBlobID(original.ID, output, 1) {
		t.Fatalf("original artifact ID missing: %+v", blob)
	}
	if run.ArtifactCount != 1 || len(run.Artifacts) != 1 || run.Artifacts[0].BlobID != blob.ID ||
		run.Artifacts[0].SHA256 != blob.SHA256 || run.Artifacts[0].Attempt != original.Attempt {
		t.Fatalf("run did not preserve the original artifact reference: %+v", run.Artifacts)
	}
	_, stream, err := f.artifacts.OpenArtifactBlob(f.ctx, original.RunID, blob.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if body, err := io.ReadAll(stream); err != nil || string(body) != result {
		t.Fatalf("artifact differs from real shell output: %q %v", body, err)
	}
	workerArtifacts, err := scylladb.OpenArtifactsRepo(f.ctx, f.writer, f.keyspace)
	if err != nil {
		t.Fatal(err)
	}
	former := scyllaworker.NativeScript{Runs: f.runs, Tasks: f.tasks, Artifacts: workerArtifacts}
	if _, err := former.Execute(f.ctx, scylladb.FixedWorkerLease{Fence: stale}, scyllaWorkerFixtureTTL); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("generation one could overwrite the newly committed result: %v", err)
	}
}
