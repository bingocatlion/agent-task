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
	"strings"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

const scyllaBinaryWorkerPrefix = "fixture-native-scylla-worker"

func scyllaWorkerBinaryEnv(f *scyllaRunnerHTTPFixture) []string {
	return scyllaBinaryEnv(f.keyspace)
}

func scyllaBinaryEnv(keyspace string, settings ...string) []string {
	return executionBinaryTestEnv(append([]string{
		"MANTIS_EXECUTION_SCYLLADB_HOSTS=" + os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_HOST"),
		"MANTIS_EXECUTION_SCYLLADB_PORT=" + os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_PORT"),
		"MANTIS_EXECUTION_SCYLLADB_DATACENTER=" + os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_DATACENTER"),
		"MANTIS_EXECUTION_SCYLLADB_KEYSPACE=" + keyspace,
		"MANTIS_EXECUTION_SCYLLADB_DEVELOPMENT=true",
		"MANTIS_EXECUTION_SCYLLADB_WORKER_LEASE_TTL=4s",
		"MANTIS_EXECUTION_SCYLLADB_WORKER_POLL_INTERVAL=100ms",
		"AGENTFLOW_INSTANCE_ID=" + scyllaBinaryWorkerPrefix,
		"AGENTFLOW_SESSION_SECRET=fixture-only-" + keyspace,
	}, settings...)...)
}

func requireScyllaWorkerBinaryCatalog(t *testing.T, f *scyllaRunnerHTTPFixture, binary string) {
	t.Helper()
	command := exec.CommandContext(f.ctx, binary, "-db-driver=scylladb", "-db-action=status")
	command.Dir, command.Env = t.TempDir(), scyllaWorkerBinaryEnv(f)
	output, err := command.Output()
	if err != nil {
		if failure, ok := err.(*exec.ExitError); ok {
			t.Fatalf("production binary could not audit the dedicated execution keyspace: %v\n%s", err, failure.Stderr)
		}
		t.Fatal(err)
	}
	var audit executionstorage.Audit
	if err := json.Unmarshal(output, &audit); err != nil || audit.Service != "mantis-execution" || audit.Driver != "scylladb" ||
		audit.Version < 15 || audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
		t.Fatalf("production binary did not audit the installed ScyllaDB catalog: %+v %v", audit, err)
	}
	gatedCtx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
	defer cancel()
	gated := exec.CommandContext(gatedCtx, binary, "-db-driver=scylladb", "-role=all", "-addr=127.0.0.1:0")
	gated.Dir, gated.Env = command.Dir, command.Env
	log, err := gated.CombinedOutput()
	if err == nil || !strings.Contains(string(log), "audited; serving this execution backend is not yet available") {
		t.Fatalf("unsupported all role did not exit through the catalog gate: %v\n%s", err, log)
	}
}

type scyllaExecutionWorkerProcess struct {
	cmd     *exec.Cmd
	logPath string
	done    chan struct{}
	err     error
}

func startScyllaExecutionWorkerProcess(t *testing.T, f *scyllaRunnerHTTPFixture, binary string) *scyllaExecutionWorkerProcess {
	t.Helper()
	dir := t.TempDir()
	log := filepath.Join(dir, "execution-worker.log")
	output, err := os.OpenFile(log, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	// The Runner API already holds this address. The compiled Worker
	// must become ready without binding a second HTTP listener.
	command := exec.Command(binary, "-db-driver=scylladb", "-role=worker", "-worker-concurrency=2",
		"-addr="+f.server.Listener.Addr().String())
	command.Dir, command.Env, command.Stdout, command.Stderr = dir, scyllaWorkerBinaryEnv(f), output, output
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	process := &scyllaExecutionWorkerProcess{cmd: command, logPath: log, done: make(chan struct{})}
	go func() {
		process.err = command.Wait()
		close(process.done)
	}()
	t.Cleanup(func() {
		select {
		case <-process.done:
		default:
			_ = command.Process.Signal(syscall.SIGTERM)
			select {
			case <-process.done:
				if process.err != nil {
					t.Errorf("native Scylla Worker failed during graceful shutdown: %v", process.err)
				}
			case <-time.After(6 * time.Second):
				_ = command.Process.Kill()
				<-process.done
				t.Error("native Scylla Worker did not stop gracefully")
			}
		}
		if t.Failed() {
			t.Logf("execution Worker PID %d exited: %v\n%s", command.Process.Pid, process.err, process.log())
		}
	})
	return process
}

func (p *scyllaExecutionWorkerProcess) log() string {
	content, _ := os.ReadFile(p.logPath)
	return string(content)
}

func (p *scyllaExecutionWorkerProcess) requireRunning(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
		t.Fatalf("native execution Worker exited: %v\n%s", p.err, p.log())
	default:
	}
}

func (p *scyllaExecutionWorkerProcess) ready(t *testing.T, ctx context.Context, instances *scylladb.EngineInstancesRepo) string {
	t.Helper()
	var id string
	awaitMongoWorkbench(t, ctx, "compiled Scylla Worker startup audit and authoritative heartbeat", func() bool {
		p.requireRunning(t)
		for _, line := range strings.Split(p.log(), "\n") {
			if !strings.Contains(line, "ScyllaDB execution Worker ready") {
				continue
			}
			for _, field := range strings.Fields(line) {
				if value, found := strings.CutPrefix(field, "worker_id="); found {
					id = strings.Trim(value, "\"'")
					break
				}
			}
		}
		if id == "" {
			return false
		}
		if !strings.HasPrefix(id, scyllaBinaryWorkerPrefix+"-") {
			t.Fatalf("configured Worker prefix did not yield a distinct process identity: %q", id)
		}
		live, err := instances.HasLiveInstance(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return live
	})
	return id
}

func TestScyllaExecutionWorkerBinaryRecoversNativeRunnerAndReleasesFIFO(t *testing.T) {
	binary := os.Getenv("MANTIS_EXECUTION_BIN")
	if binary == "" {
		t.Skip("set MANTIS_EXECUTION_BIN to the production execution binary")
	}
	runnerBinary := scyllaNativeRunnerBinary(t)
	f := newScyllaRunnerHTTPFixture(t)
	requireScyllaWorkerBinaryCatalog(t, f, binary)
	runner, runnerID := startScyllaNativeRunner(t, f, runnerBinary)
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
	instances, err := scylladb.OpenEngineInstancesRepo(f.ctx, f.writer, f.keyspace)
	if err != nil {
		t.Fatal(err)
	}

	const output = "worker-result.txt"
	const contents = "same Runner attempt survived the deployed Worker failure"
	script := "printf 'once\\n' >> start-count\n" +
		"while [ ! -f continue-original ]; do /bin/sleep 0.05; done\n" +
		"printf '%s' '" + contents + "' > " + output + "\n"
	original := submitScyllaCleanupV12Run(t, f, admission, runnerID, "worker-binary-original", script, output)
	follower := submitScyllaCleanupV12Run(t, f, admission, runnerID, "worker-binary-follower",
		"printf 'follower\\n' > follower-started\nwhile [ ! -f continue-follower ]; do /bin/sleep 0.05; done\n", "")
	for _, run := range []domain.Run{original, follower} {
		queued, found, err := queue.ReadTicket(f.ctx, runnerID, run.ID)
		if err != nil || !found || queued.State != scylladb.FixedAdmissionQueued {
			t.Fatalf("test did not start with a genuinely queued run %s: found=%t error=%v", run.ID, found, err)
		}
	}

	first := startScyllaExecutionWorkerProcess(t, f, binary)
	firstID := first.ready(t, f.ctx, instances)
	workspaceRoot := filepath.Join(filepath.Dir(runner.logPath), "workspace", "runs")
	originalRoot := filepath.Join(workspaceRoot, original.ID)
	originalWorkspace := filepath.Join(originalRoot, "workspace")
	originalTaskID, err := scylladb.FixedNativeScriptTaskID(original.ID, "shell", 1)
	if err != nil {
		t.Fatal(err)
	}
	var before scylladb.FixedWorkerLease
	var started domain.RunnerTask
	awaitMongoWorkbench(t, f.ctx, "production Worker promoted first and leased the real Runner task", func() bool {
		first.requireRunning(t)
		runner.requireRunning(t)
		claim, found, err := f.runs.ReadCurrentFixedWorkerClaim(f.ctx, original.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !found || claim.State != scylladb.FixedWorkerClaimGranted {
			return false
		}
		before, found, err = f.runs.ReadFixedWorkerLease(f.ctx, claim.Guard)
		if err != nil {
			t.Fatal(err)
		}
		if !found || !before.Live || before.Fence.WorkerID != firstID || before.Fence.Generation != 1 {
			return false
		}
		started, found = f.tasks.RunnerTask(originalTaskID)
		if found && (started.Status == domain.RunnerTaskFailed || started.Status == domain.RunnerTaskCanceled) {
			t.Fatalf("original Runner script failed: %s", started.Error)
		}
		body, err := os.ReadFile(filepath.Join(originalWorkspace, "start-count"))
		return found && started.Status == domain.RunnerTaskRunning && started.Attempt == 1 && err == nil && string(body) == "once\n"
	})
	held := before.Ticket
	requireScyllaCleanupV12Load(t, f, queue, runnerID, 1, 1)
	if err := first.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-first.done:
		if first.err == nil {
			t.Fatal("first production Worker did not terminate as expected")
		}
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}

	second := startScyllaExecutionWorkerProcess(t, f, binary)
	secondID := second.ready(t, f.ctx, instances)
	if secondID == firstID {
		t.Fatal("separately deployed Workers reused the same authority identity")
	}
	awaitMongoWorkbench(t, f.ctx, "replacement production Worker took over the original lease", func() bool {
		second.requireRunning(t)
		runner.requireRunning(t)
		lease, found, err := f.runs.ReadFixedWorkerLease(f.ctx, before.Fence.FirstClaim)
		if err != nil {
			var coded interface{ Code() int }
			var timed interface{ Timeout() bool }
			switch {
			case errors.As(err, &coded):
				t.Logf("worker recovery lease read kind=cql-request code=%d", coded.Code())
			case errors.Is(err, context.DeadlineExceeded), errors.As(err, &timed) && timed.Timeout():
				t.Log("worker recovery lease read kind=timeout")
			case errors.Is(err, context.Canceled):
				t.Log("worker recovery lease read kind=context-canceled")
			case strings.Contains(err.Error(), "read ScyllaDB run command:"):
				t.Log("worker recovery lease read kind=cql-client")
			default:
				t.Log("worker recovery lease read kind=command-validation")
			}
			t.Fatal(err)
		}
		return found && lease.Live && lease.Fence.WorkerID == secondID && lease.Fence.Generation == 2 && lease.Ticket == held
	})
	if observed, found := f.tasks.RunnerTask(originalTaskID); !found || observed.Attempt != started.Attempt ||
		observed.StartedAt == nil || started.StartedAt == nil || !observed.StartedAt.Equal(*started.StartedAt) {
		t.Fatal("Worker takeover replaced its original Runner attempt")
	}
	if body, err := os.ReadFile(filepath.Join(originalWorkspace, "start-count")); err != nil || string(body) != "once\n" {
		t.Fatalf("the real Runner did not keep its one shell execution: %q %v", body, err)
	}
	if err := os.WriteFile(filepath.Join(originalWorkspace, "continue-original"), nil, 0o600); err != nil {
		t.Fatal(err)
	}

	followerWorkspace := filepath.Join(workspaceRoot, follower.ID, "workspace")
	var final scylladb.FixedRunAdmission
	var next scylladb.FixedAdmissionTicket
	awaitMongoWorkbench(t, f.ctx, "actual Worker persisted result, cleaned original workspace and promoted next FIFO run", func() bool {
		second.requireRunning(t)
		runner.requireRunning(t)
		var found bool
		final, found, err = f.runs.ReadFixedRunAdmission(f.ctx, original.ID)
		if err != nil {
			t.Fatal(err)
		}
		if found && final.Run.Status == "failed" {
			t.Fatal("original run did not retain the successful Runner result")
		}
		if !found || final.State != scylladb.FixedAdmissionReleased {
			return false
		}
		next, found, err = queue.ReadTicket(f.ctx, runnerID, follower.ID)
		if err != nil {
			t.Fatal(err)
		}
		_, markerErr := os.Stat(filepath.Join(followerWorkspace, "follower-started"))
		return found && next.State == scylladb.FixedAdmissionHeld && markerErr == nil
	})
	if final.Run.Status != "succeeded" || final.Run.Generation != 2 || final.Run.WorkspaceCleanedAt.IsZero() ||
		final.Ticket.Version != held.Version+1 || final.Ticket.Sequence != held.Sequence || final.Ticket.Epoch != held.Epoch ||
		next.Sequence <= held.Sequence {
		t.Fatalf("replacement Worker did not release the exact original reservation: run status=%q generation=%d", final.Run.Status, final.Run.Generation)
	}
	requireScyllaCleanupV12Load(t, f, queue, runnerID, 1, 0)
	if _, err := os.Stat(originalRoot); !os.IsNotExist(err) {
		t.Fatalf("compiled Worker accepted a cleanup without removing the original workspace: %v", err)
	}
	result, found := f.tasks.RunnerTask(originalTaskID)
	if !found || result.Attempt != 1 || result.Status != domain.RunnerTaskSuccess || result.Outputs == nil ||
		!domain.ValidRunnerWorkspaceIdentity(result.Outputs.WorkspaceIdentity) {
		t.Fatal("original Runner receipt did not survive the Worker restart")
	}
	blob := result.Outputs.FileBlobs[output]
	if final.Run.ArtifactCount != 1 || len(final.Run.Artifacts) != 1 || blob.ID == "" ||
		final.Run.Artifacts[0].BlobID != blob.ID || final.Run.Artifacts[0].SHA256 != blob.SHA256 {
		t.Fatal("Worker or cleanup lost the original artifact reference")
	}
	stored, input, err := f.artifacts.OpenArtifactBlob(f.ctx, original.ID, blob.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	data, err := io.ReadAll(input)
	if err != nil || stored != blob || string(data) != contents {
		t.Fatalf("actual output did not survive the original physical workspace cleanup: %v", err)
	}
	if err := os.WriteFile(filepath.Join(followerWorkspace, "continue-follower"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	awaitMongoWorkbench(t, f.ctx, "follower obtained its own clean terminal release", func() bool {
		second.requireRunning(t)
		runner.requireRunning(t)
		current, found, err := f.runs.ReadFixedRunAdmission(f.ctx, follower.ID)
		if err != nil {
			t.Fatal(err)
		}
		return found && current.State == scylladb.FixedAdmissionReleased && current.Run.Status == "succeeded"
	})
	requireScyllaCleanupV12Load(t, f, queue, runnerID, 0, 0)
	verifyScyllaWorkerBinaryLeavesUnsupportedQueued(t, f, admission, queue, second, original)
	if err := second.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	drain, cancel := context.WithTimeout(f.ctx, 6*time.Second)
	defer cancel()
	select {
	case <-second.done:
		if second.err != nil {
			t.Fatalf("successor did not exit after a graceful shutdown: %v", second.err)
		}
	case <-drain.Done():
		t.Fatalf("successor did not stop within the shutdown window: %v", drain.Err())
	}
	if live, err := instances.HasLiveInstance(f.ctx, secondID); err != nil || live {
		t.Fatalf("successor's own heartbeat remained after graceful shutdown: live=%t error=%v", live, err)
	}
	t.Logf("production Worker PID %d to %d; original Runner task %s retained attempt %d", first.cmd.Process.Pid,
		second.cmd.Process.Pid, originalTaskID, result.Attempt)
}

func verifyScyllaWorkerBinaryLeavesUnsupportedQueued(t *testing.T, f *scyllaRunnerHTTPFixture,
	admission *scylladb.FixedAdmissionCoordinator, queue *scylladb.FixedAdmissionQueue, worker *scyllaExecutionWorkerProcess, original domain.Run,
) {
	t.Helper()
	workflow := original.WorkflowSnapshot
	workflow.Nodes = []domain.WorkflowNode{
		{ID: "shell", Type: "script", Script: "printf unsupported"},
		{ID: "other", Type: "script", Script: "printf unsupported"},
	}
	workflow.Edges = nil
	execution := original.ExecutionContext
	execution.RunID, execution.TraceID = "", ""
	proposed := domain.Run{WorkflowID: workflow.ID, WorkflowSnapshot: workflow, Status: "queued",
		ExecutionContext: execution, Nodes: map[string]*domain.NodeRun{
			"shell": {NodeID: "shell", Status: "pending"}, "other": {NodeID: "other", Status: "pending"},
		}}
	dispatch := runstore.Dispatch{ProjectID: scyllaRunnerProjectID, DispatchKey: "worker-binary-unsupported", Fingerprint: strings.Repeat("b", 64)}
	if _, created, err := admission.Submit(f.ctx, proposed, dispatch); created || !errors.Is(err, scylladb.ErrFixedNativeScriptUnsupported) {
		t.Fatalf("current admission accepted an unsupported workflow: created=%t error=%v", created, err)
	}

	// A retained queue offer can predate the current admission check. Install
	// the original command and ticket in the fixture before checking the Worker.
	run, created, err := f.runs.CreateFixedAdmissionRun(f.ctx, proposed, dispatch)
	if err != nil || !created {
		t.Fatalf("could not seed the retained unsupported run: %v", err)
	}
	operation, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	queued, err := queue.Enqueue(f.ctx, execution.ExecutionRunnerID, run.ID, operation)
	if err != nil {
		t.Fatalf("could not seed the retained unsupported queue offer: %v", err)
	}
	if _, err := f.runs.AttachFixedRunTicket(f.ctx, queued); err != nil {
		t.Fatalf("could not attach the retained unsupported queue offer: %v", err)
	}
	// Several configured Worker poll cycles allow the only queued head to
	// be seen with a free Runner slot before we inspect its authority.
	window := time.NewTimer(700 * time.Millisecond)
	defer window.Stop()
	select {
	case <-window.C:
		worker.requireRunning(t)
	case <-worker.done:
		worker.requireRunning(t)
	case <-f.ctx.Done():
		t.Fatal(f.ctx.Err())
	}
	ticket, found, err := queue.ReadTicket(f.ctx, execution.ExecutionRunnerID, run.ID)
	if err != nil || !found || ticket.State != scylladb.FixedAdmissionQueued {
		t.Fatalf("Worker converted an unsupported pipeline into a held reservation: %v", err)
	}
	if _, found, err := f.runs.ReadCurrentFixedWorkerClaim(f.ctx, run.ID); err != nil || found {
		t.Fatalf("unsupported pipeline acquired Worker authority: found=%t error=%v", found, err)
	}
	for _, task := range f.tasks.RunnerTasks() {
		if task.RunID == run.ID {
			t.Fatal("unsupported pipeline published a Runner task")
		}
	}
	requireScyllaCleanupV12Load(t, f, queue, execution.ExecutionRunnerID, 0, 1)
}
