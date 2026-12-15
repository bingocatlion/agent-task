// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/scyllaworker"

	"github.com/gocql/gocql"
)

const (
	scyllaV12PrepareCleanup = "v12-prepare-cleanup"
	scyllaV12ReleaseTicket  = "v12-release-ticket"
	scyllaV12MirrorRelease  = "v12-mirror-release"
)

// Each child opens an independent Scylla session. It exits at exactly one
// durable boundary before the next child is allowed to reconcile.
func runScyllaCleanupV12WorkerChild(t *testing.T, ctx context.Context, command scyllaWorkerFixtureCommand,
	session *gocql.Session, runs *scylladb.RunsRepo, runners *scylladb.RunnersRepo, tasks *scylladb.RunnerTasksRepo,
) bool {
	t.Helper()
	switch command.Mode {
	case scyllaV12PrepareCleanup, scyllaV12ReleaseTicket, scyllaV12MirrorRelease:
	default:
		return false
	}
	admission, err := scylladb.OpenFixedAdmissionCoordinator(ctx, session, command.Keyspace, runs, runners)
	if err != nil {
		t.Fatal(err)
	}
	id := command.Ticket.RunID
	switch command.Mode {
	case scyllaV12PrepareCleanup:
		task, err := admission.PrepareNativeWorkspaceCleanup(ctx, id, tasks)
		if err != nil || task.RunID != id || task.Action != domain.RunnerTaskActionCleanupRun ||
			task.RunnerID != command.Ticket.RunnerID || !domain.ValidRunnerWorkspaceIdentity(task.ExpectedWorkspaceIdentity) {
			t.Fatalf("prepare the exact managed cleanup request: %v", err)
		}
	case scyllaV12ReleaseTicket:
		held, err := admission.ConfirmNativeWorkspaceCleanup(ctx, id, tasks)
		if err != nil || held != command.Ticket {
			t.Fatalf("confirm cleanup did not authorize its original reservation: %v", err)
		}
		released, err := admission.ReleaseNativeWorkspaceTicket(ctx, id)
		if err != nil || released.RunID != id || released.RunnerID != held.RunnerID || released.Sequence != held.Sequence ||
			released.Epoch != held.Epoch || released.State != scylladb.FixedAdmissionReleased || released.Version != held.Version+1 {
			t.Fatalf("release the original Runner ticket before mirroring: %v", err)
		}
	case scyllaV12MirrorRelease:
		run, err := admission.ReleaseNativeWorkspaceReservation(ctx, id)
		if err != nil || run.ID != id || run.Status != "succeeded" || run.AdmissionState != scylladb.FixedAdmissionReleased {
			t.Fatalf("resume the exact pending release: state=%q error=%v", run.AdmissionState, err)
		}
	}
	t.Logf("Worker PID %d completed %s for %s", os.Getpid(), command.Mode, id)
	return true
}

func waitScyllaCleanupV12Worker(t *testing.T, ctx context.Context, child *scyllaWorkerChild) {
	t.Helper()
	select {
	case <-child.done:
		if child.err != nil {
			t.Fatalf("Worker PID %d did not reach the expected durable boundary: %v", child.command.Process.Pid, child.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func submitScyllaCleanupV12Run(t *testing.T, f *scyllaRunnerHTTPFixture, admission *scylladb.FixedAdmissionCoordinator,
	runnerID, key, script, output string,
) domain.Run {
	t.Helper()
	node := domain.WorkflowNode{ID: "shell", Name: "Shell", Type: "script", Script: script}
	if output != "" {
		node.ArtifactOutputs = []domain.ArtifactContract{{Name: output, Path: output, Required: true}}
	}
	workflow := domain.WorkflowDefinition{ID: "scylla-cleanup-v12-flow", ProjectID: scyllaRunnerProjectID,
		SandboxSnapshot: domain.RunnerSandbox(domain.SandboxProfile{ID: "cleanup-v12-native", Name: "Cleanup native", Driver: domain.SandboxDriverNative}),
		Nodes:           []domain.WorkflowNode{node}}
	proposed := domain.Run{WorkflowID: workflow.ID, WorkflowSnapshot: workflow, Status: "queued",
		ExecutionContext: domain.TelemetryContext{ProjectID: scyllaRunnerProjectID, ResponsibleUserID: f.ownerID,
			ExecutionMode: domain.ExecutionModeRunner, ExecutionRunnerID: runnerID, ExecutionPinned: true,
			RunnerWorkspaceLayout: domain.RunnerWorkspaceLayoutShared},
		Nodes: map[string]*domain.NodeRun{"shell": {NodeID: "shell", Status: "pending"}}}
	run, created, err := admission.Submit(f.ctx, proposed, runstore.Dispatch{ProjectID: scyllaRunnerProjectID,
		DispatchKey: key, Fingerprint: strings.Repeat("e", 64)})
	if err != nil || !created {
		t.Fatalf("submit %s: %v", key, err)
	}
	return run
}

func promoteScyllaCleanupV12Run(t *testing.T, f *scyllaRunnerHTTPFixture, admission *scylladb.FixedAdmissionCoordinator,
	queue *scylladb.FixedAdmissionQueue, runnerID, runID string,
) scylladb.FixedAdmissionTicket {
	t.Helper()
	changes, err := admission.PromoteRunner(f.ctx, runnerID)
	if err != nil || !slices.Equal(changes.Promoted, []string{runID}) {
		t.Fatalf("promote held reservation %s: %+v %v", runID, changes, err)
	}
	ticket, found, err := queue.ReadTicket(f.ctx, runnerID, runID)
	if err != nil || !found || ticket.State != scylladb.FixedAdmissionHeld {
		t.Fatalf("original Runner slot was not held: found=%t error=%v", found, err)
	}
	return ticket
}

func requireScyllaCleanupV12Load(t *testing.T, f *scyllaRunnerHTTPFixture, queue *scylladb.FixedAdmissionQueue, runnerID string,
	occupied, queued int,
) {
	t.Helper()
	load, err := queue.Load(f.ctx, runnerID)
	if err != nil || load.OccupiedRuns != occupied || load.QueuedRuns != queued {
		t.Fatalf("Runner quota wanted occupied=%d queued=%d, got %+v error=%v", occupied, queued, load, err)
	}
}

func TestScyllaExecutionNativeWorkspaceCleanupAndReleaseRecovery(t *testing.T) {
	binary := scyllaNativeRunnerBinary(t)
	f := newScyllaRunnerHTTPFixture(t)
	runner, runnerID := startScyllaNativeRunner(t, f, binary)
	f.grantRunnerProject(t, runnerID)
	if err := f.runners.SetOwnedRunnerRunLimit(f.ctx, runnerID, f.ownerID, 1); err != nil {
		t.Fatal(err)
	}
	admission, err := scylladb.OpenFixedAdmissionCoordinator(f.ctx, f.writer, f.keyspace, f.runs, f.runners)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := scylladb.OpenFixedAdmissionQueue(f.ctx, f.writer, f.keyspace)
	if err != nil {
		t.Fatal(err)
	}

	const output = "retained-artifact.txt"
	const contents = "released-only-after-original-workspace"
	const marker = ".mantis-workspace-identity"
	script := "if (exec 3< ../" + marker + ") 2>/dev/null; then exit 61; fi\n" +
		"printf 'started\\n' > shell-started\n" +
		"while [ ! -f finish-shell ]; do /bin/sleep 0.05; done\n" +
		"printf '%s' '" + contents + "' > " + output + "\n"
	original := submitScyllaCleanupV12Run(t, f, admission, runnerID, "cleanup-v12-original", script, output)
	tail := submitScyllaCleanupV12Run(t, f, admission, runnerID, "cleanup-v12-follower", "printf queued", "")
	held := promoteScyllaCleanupV12Run(t, f, admission, queue, runnerID, original.ID)
	requireScyllaCleanupV12Load(t, f, queue, runnerID, 1, 1)
	command := scyllaWorkerFixtureCommand{Keyspace: f.keyspace, Mode: "first-running", Ticket: held,
		Guard: scylladb.WorkerClaimGuard{RunID: original.ID, Epoch: 1, OperationID: scyllaWorkerOperation(t)}}
	scriptWorker := startScyllaWorkerChild(t, f.ctx, command)
	workspaceRoot := filepath.Join(filepath.Dir(runner.logPath), "workspace")
	runRoot := filepath.Join(workspaceRoot, "runs", original.ID)
	scriptWorkspace := filepath.Join(runRoot, "workspace")
	artifactTaskID, err := scylladb.FixedNativeScriptTaskID(original.ID, "shell", 1)
	if err != nil {
		t.Fatal(err)
	}
	awaitMongoWorkbench(t, f.ctx, "real managed shell started without access to its identity marker", func() bool {
		runner.requireRunning(t)
		task, found := f.tasks.RunnerTaskControl(artifactTaskID)
		if found && (task.Status == domain.RunnerTaskFailed || task.Status == domain.RunnerTaskCanceled) {
			t.Fatal("managed shell failed before its release latch")
		}
		body, err := os.ReadFile(filepath.Join(scriptWorkspace, "shell-started"))
		return err == nil && string(body) == "started\n" && found && task.Status == domain.RunnerTaskRunning
	})
	if identity, err := os.Lstat(filepath.Join(runRoot, marker)); err != nil || !identity.Mode().IsRegular() {
		t.Fatalf("Runner did not pin the actual workspace outside the shell directory: %v", err)
	}
	if _, err := admission.PrepareNativeWorkspaceCleanup(f.ctx, original.ID, f.tasks); !errors.Is(err, scylladb.ErrFixedAdmissionCleanupRequired) {
		t.Fatalf("cleanup was not blocked by the active shell: %v", err)
	}
	if _, err := admission.ReleaseNativeWorkspaceTicket(f.ctx, original.ID); !errors.Is(err, scylladb.ErrFixedAdmissionCleanupRequired) {
		t.Fatalf("quota release bypassed the active shell: %v", err)
	}

	sibling := filepath.Join(workspaceRoot, "runs", "legacy-neighbor", "keep.txt")
	if err := os.MkdirAll(filepath.Dir(sibling), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sibling, []byte("keep sibling"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(scriptWorkspace, "finish-shell"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	waitScyllaCleanupV12Worker(t, f.ctx, scriptWorker)
	originalTask, found := f.tasks.RunnerTask(artifactTaskID)
	if !found || originalTask.Status != domain.RunnerTaskSuccess || originalTask.Attempt != 1 || originalTask.Outputs == nil ||
		!domain.ValidRunnerWorkspaceIdentity(originalTask.Outputs.WorkspaceIdentity) {
		t.Fatal("original Runner result omitted its closed workspace identity")
	}
	if artifact, ok := originalTask.Outputs.FileBlobs[output]; !ok || artifact.ID != domain.RunnerOutputBlobID(artifactTaskID, output, 1) {
		t.Fatal("original Runner did not upload its declared output")
	}

	forged := domain.RunnerTask{ID: "forged-native-cleanup", RunID: original.ID, RunnerID: runnerID, Provider: "terminal",
		Action: domain.RunnerTaskActionCleanupRun, Workspace: "runs/" + original.ID, MaxAttempts: 1,
		ExpectedWorkspaceIdentity: originalTask.Outputs.WorkspaceIdentity}
	if err := f.tasks.PutRunnerTask(forged); !errors.Is(err, scylladb.ErrRunnerTaskUnsupported) {
		t.Fatalf("a scoped but unauthorized cleanup task was not rejected: %v", err)
	}
	if _, found := f.tasks.RunnerTask(forged.ID); found {
		t.Fatal("forged managed cleanup wrote an authoritative task")
	}
	if _, err := admission.ReleaseNativeWorkspaceTicket(f.ctx, original.ID); !errors.Is(err, scylladb.ErrFixedAdmissionCleanupRequired) {
		t.Fatalf("valid script completion bypassed the cleanup receipt: %v", err)
	}

	command.Mode = scyllaV12PrepareCleanup
	waitScyllaCleanupV12Worker(t, f.ctx, startScyllaWorkerChild(t, f.ctx, command))
	var cleanup domain.RunnerTask
	awaitMongoWorkbench(t, f.ctx, "actual Runner cleanup completed before Run reconciliation", func() bool {
		runner.requireRunning(t)
		for _, candidate := range f.tasks.RunnerTasks() {
			if candidate.RunID != original.ID || candidate.ID == artifactTaskID {
				continue
			}
			task, found := f.tasks.RunnerTask(candidate.ID)
			if !found || task.Action != domain.RunnerTaskActionCleanupRun {
				continue
			}
			if task.Status == domain.RunnerTaskFailed || task.Status == domain.RunnerTaskCanceled {
				t.Fatalf("real workspace cleanup failed: %s", task.Error)
			}
			if task.Status == domain.RunnerTaskSuccess {
				cleanup = task
				return true
			}
		}
		return false
	})
	if cleanup.RunnerID != runnerID || cleanup.Workspace != "runs/"+original.ID || cleanup.Attempt != 1 ||
		cleanup.StartedAt == nil || cleanup.CompletedAt == nil || cleanup.ExitCode == nil || *cleanup.ExitCode != 0 ||
		cleanup.Outputs == nil || cleanup.ExpectedWorkspaceIdentity != originalTask.Outputs.WorkspaceIdentity ||
		cleanup.Outputs.WorkspaceIdentity != originalTask.Outputs.WorkspaceIdentity {
		t.Fatal("cleanup receipt did not identify the exact original workspace and attempt")
	}
	if _, err := os.Stat(runRoot); !os.IsNotExist(err) {
		t.Fatalf("actual Runner left the original workspace behind: %v", err)
	}
	if body, err := os.ReadFile(sibling); err != nil || string(body) != "keep sibling" {
		t.Fatalf("cleanup modified a legacy sibling workspace: %v", err)
	}
	before, found, err := f.runs.ReadFixedRunAdmission(f.ctx, original.ID)
	if err != nil || !found || before.Ticket != held || before.Run.Status != "succeeded" {
		t.Fatalf("cleanup completion unexpectedly changed the Run admission projection: found=%t error=%v", found, err)
	}
	requireScyllaCleanupV12Load(t, f, queue, runnerID, 1, 1)

	command.Mode = scyllaV12ReleaseTicket
	waitScyllaCleanupV12Worker(t, f.ctx, startScyllaWorkerChild(t, f.ctx, command))
	released, found, err := queue.ReadTicket(f.ctx, runnerID, original.ID)
	if err != nil || !found || released.State != scylladb.FixedAdmissionReleased || released.Version != held.Version+1 {
		t.Fatalf("release permission was not committed once in the Runner ledger: found=%t error=%v", found, err)
	}
	pending, err := queue.Pending(f.ctx, runnerID, 8)
	if err != nil || !slices.Equal(pending, []scylladb.FixedAdmissionTicket{released}) {
		t.Fatalf("release recovery receipt missing before Run mirroring: %v", err)
	}
	unmirrored, found, err := f.runs.ReadFixedRunAdmission(f.ctx, original.ID)
	if err != nil || !found || unmirrored.Ticket != held {
		t.Fatalf("Runner-side release prematurely rewrote Run admission: found=%t error=%v", found, err)
	}
	requireScyllaCleanupV12Load(t, f, queue, runnerID, 0, 1)

	command.Mode = scyllaV12MirrorRelease
	waitScyllaCleanupV12Worker(t, f.ctx, startScyllaWorkerChild(t, f.ctx, command))
	final, found, err := f.runs.ReadFixedRunAdmission(f.ctx, original.ID)
	if err != nil || !found || final.Ticket != released || final.Run.Status != "succeeded" || final.Run.ArtifactCount != 1 ||
		!final.Run.WorkspaceCleanedAt.Equal(*cleanup.CompletedAt) {
		t.Fatalf("recovery did not project the original release and artifact: found=%t error=%v", found, err)
	}
	pending, err = queue.Pending(f.ctx, runnerID, 8)
	if err != nil || len(pending) != 0 {
		t.Fatalf("exact release receipt was not acknowledged after mirroring: %v", err)
	}
	promoted := promoteScyllaCleanupV12Run(t, f, admission, queue, runnerID, tail.ID)
	if promoted.Sequence <= held.Sequence {
		t.Fatal("the next reservation lost its original FIFO order")
	}
	if _, err := admission.ReleaseNativeWorkspaceReservation(f.ctx, original.ID); err != nil {
		t.Fatalf("exact completed release was not replayable: %v", err)
	}
	if changes, err := admission.PromoteRunner(f.ctx, runnerID); err != nil || len(changes.Promoted) != 0 {
		t.Fatalf("replaying the old release incorrectly advanced the queue: %+v %v", changes, err)
	}
	requireScyllaCleanupV12Load(t, f, queue, runnerID, 1, 0)
	if len(final.Run.Artifacts) != 1 || final.Run.Artifacts[0].BlobID != originalTask.Outputs.FileBlobs[output].ID {
		t.Fatal("workspace cleanup changed the artifact reference")
	}
	_, stream, err := f.artifacts.OpenArtifactBlob(f.ctx, original.ID, final.Run.Artifacts[0].BlobID)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if body, err := io.ReadAll(stream); err != nil || string(body) != contents {
		t.Fatalf("artifact bytes were not retained after physical workspace deletion: %v", err)
	}
}

func TestScyllaExecutionNativeWorkspaceCleanupRejectsExpiredRunnerAttempt(t *testing.T) {
	f := newScyllaRunnerHTTPFixture(t)
	client := &http.Client{Timeout: 8 * time.Second}
	var machine struct{ RunnerID string }
	scyllaRunnerRequest(t, f.ctx, client, f.server.URL, http.MethodPost, "/runners/register", map[string]any{
		"name": "ambiguous-native-receipt-fixture", "os": runtime.GOOS, "arch": runtime.GOARCH, "version": "99.0.0",
		"nativeSandboxAvailable": true, "runtimes": []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}},
	}, map[string]string{"Authorization": "Bearer " + f.personalToken}, http.StatusOK, &machine)
	if machine.RunnerID == "" {
		t.Fatal("could not register the dedicated lease-expiry fixture")
	}
	f.grantRunnerProject(t, machine.RunnerID)
	admission, err := scylladb.OpenFixedAdmissionCoordinator(f.ctx, f.writer, f.keyspace, f.runs, f.runners)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := scylladb.OpenFixedAdmissionQueue(f.ctx, f.writer, f.keyspace)
	if err != nil {
		t.Fatal(err)
	}
	original := submitScyllaCleanupV12Run(t, f, admission, machine.RunnerID, "cleanup-v12-ambiguous", "printf unknown", "")
	held := promoteScyllaCleanupV12Run(t, f, admission, queue, machine.RunnerID, original.ID)
	claims, err := scylladb.OpenFixedWorkerClaims(admission)
	if err != nil {
		t.Fatal(err)
	}
	guard := scylladb.WorkerClaimGuard{RunID: original.ID, Epoch: 1, OperationID: scyllaWorkerOperation(t)}
	claim, err := claims.Claim(f.ctx, held, "ambiguous-receipt-worker", guard, 12*time.Second, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	fence := scylladb.FixedWorkerLeaseFence{FirstClaim: guard, WorkerID: claim.WorkerID, Generation: claim.Generation}
	artifacts, err := scylladb.OpenArtifactsRepo(f.ctx, f.writer, f.keyspace)
	if err != nil {
		t.Fatal(err)
	}
	worker := scyllaworker.NativeScript{Runs: f.runs, Tasks: f.tasks, Artifacts: artifacts}
	intent, err := worker.Dispatch(f.ctx, fence)
	if err != nil {
		t.Fatal(err)
	}
	task, found, err := f.tasks.ClaimRunnerTask(machine.RunnerID, []string{"terminal"}, time.Now(), time.Second, true)
	if err != nil || !found || task.ID != intent.Task.ID || task.Attempt != 1 {
		t.Fatalf("could not allocate an exact Runner receipt to abandon: found=%t error=%v", found, err)
	}
	// Persist a genuinely accepted Start in Scylla, then let its Runner
	// lease expire without manufacturing a process result or exit proof.
	if err := f.tasks.StartRunnerTask(task.ID, machine.RunnerID, task.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	awaitMongoWorkbench(t, f.ctx, "original Runner task expires without a completion acknowledgement", func() bool {
		if _, err := f.tasks.ExpireRunnerTasks(time.Now()); err != nil {
			t.Fatal(err)
		}
		result, found := f.tasks.RunnerTask(task.ID)
		return found && result.Status == domain.RunnerTaskFailed && result.Error == runnertaskstore.LeaseExpiredFailure
	})
	run, err := f.runs.CompleteFixedNativeScript(f.ctx, fence, f.tasks, artifacts)
	if err != nil || run.Status != "failed" || run.ID != original.ID {
		t.Fatalf("expired Runner attempt was not recorded on the original run: status=%q error=%v", run.Status, err)
	}
	receipt, found, err := f.runs.ReadFixedNativeScript(f.ctx, original.ID)
	if err != nil || !found || !receipt.Completed || !receipt.RunnerLeaseExpired || receipt.RunnerAttempt != 1 {
		t.Fatalf("original result was not preserved as uncertain: found=%t error=%v", found, err)
	}
	if _, err := admission.PrepareNativeWorkspaceCleanup(f.ctx, original.ID, f.tasks); !errors.Is(err, scylladb.ErrFixedAdmissionCleanupRequired) {
		t.Fatalf("expired Runner receipt was mistaken for proof of process exit: %v", err)
	}
	if _, err := admission.ReleaseNativeWorkspaceTicket(f.ctx, original.ID); !errors.Is(err, scylladb.ErrFixedAdmissionCleanupRequired) {
		t.Fatalf("release did not retain the ambiguous original attempt's reservation: %v", err)
	}
	requireScyllaCleanupV12Load(t, f, queue, machine.RunnerID, 1, 0)
	if outstanding, err := f.tasks.OutstandingDispatchRunnerWork(original.ID); err != nil || !outstanding {
		t.Fatalf("uncertain original attempt was no longer outstanding: outstanding=%t error=%v", outstanding, err)
	}
}
