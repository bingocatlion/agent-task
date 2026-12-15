// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBinaryRunnerRecoversCleanupBeforeRelease(t *testing.T) {
	execution := os.Getenv("MANTIS_EXECUTION_BIN")
	if execution == "" {
		t.Skip("set MANTIS_EXECUTION_BIN to the production execution binary")
	}
	f := newScyllaRunnerHTTPFixture(t)
	requireScyllaWorkerBinaryCatalog(t, f, execution)
	binary := scyllaNativeRunnerBinary(t)
	target, err := url.Parse(f.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	type interceptedCleanup struct {
		id      string
		outputs *domain.RunnerTaskOutputs
		err     error
	}
	blocked := make(chan interceptedCleanup, 1)
	proxy := httputil.NewSingleHostReverseProxy(target)
	var intercept sync.Once
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, task := strings.CutPrefix(r.URL.Path, "/runners/tasks/")
		id, complete := strings.CutSuffix(id, "/complete")
		drop := false
		if r.Method == http.MethodPost && task && complete && strings.HasPrefix(id, "rt-scc-") {
			intercept.Do(func() { drop = true })
		}
		if !drop {
			proxy.ServeHTTP(w, r)
			return
		}
		var request struct {
			Status  string
			Outputs *domain.RunnerTaskOutputs
		}
		err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&request)
		if err == nil && request.Status != domain.RunnerTaskSuccess {
			err = fmt.Errorf("native Runner reported cleanup status %q", request.Status)
		}
		blocked <- interceptedCleanup{id: id, outputs: request.Outputs, err: err}
		// This terminal result must never reach the underlying API.
		select {
		case <-r.Context().Done():
		case <-f.ctx.Done():
		}
	}))
	t.Cleanup(gateway.Close)
	var bind struct{ Code string }
	scyllaRunnerRequest(t, f.ctx, &http.Client{Timeout: 8 * time.Second}, f.server.URL,
		http.MethodPost, "/api/runners/bind-codes", nil, map[string]string{"Authorization": "Bearer " + f.personalToken}, http.StatusOK, &bind)
	if bind.Code == "" {
		t.Fatal("fixture did not receive a Runner binding")
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	sandbox := "bwrap"
	if runtime.GOOS == "darwin" {
		sandbox = "sandbox-exec"
	}
	for _, name := range []string{"sh", sandbox} {
		path, err := exec.LookPath(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(path, filepath.Join(bin, name)); err != nil {
			t.Fatal(err)
		}
	}
	workspace := filepath.Join(root, "workspace")
	statePath := filepath.Join(root, "state.json")
	startRunner := func(name string) (*exec.Cmd, <-chan error) {
		t.Helper()
		cmd := exec.Command(binary, "-server", gateway.URL, "-name", "recoverable-cleanup-runner",
			"-state", statePath, "-workspace", workspace, "-heartbeat", "1s", "-long-poll", "2s", "-auto-update=false")
		cmd.Dir, cmd.Env = root, executionBinaryTestEnv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN="+bind.Code, "PATH="+bin)
		log, err := os.OpenFile(filepath.Join(root, name+".log"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer log.Close()
		cmd.Stdout, cmd.Stderr = log, log
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			done <- cmd.Wait()
			close(done)
		}()
		t.Cleanup(func() {
			_ = cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-done:
			case <-time.After(6 * time.Second):
				_ = cmd.Process.Kill()
				<-done
			}
			if t.Failed() {
				data, _ := os.ReadFile(filepath.Join(root, name+".log"))
				t.Log(string(data))
			}
		})
		return cmd, done
	}
	first, stopped := startRunner("first-runner")
	var state struct{ RunnerID string }
	awaitMongoWorkbench(t, f.ctx, "registered recoverable cleanup Runner", func() bool {
		data, err := os.ReadFile(statePath)
		if err != nil || json.Unmarshal(data, &state) != nil || state.RunnerID == "" {
			return false
		}
		runner, found := f.runners.Runner(state.RunnerID)
		return found && runner.OwnerUserID == f.ownerID && runner.Status == domain.RunnerStatusOnline && runner.SupportsRecoverableWorkspaceCleanup()
	})
	runnerID := state.RunnerID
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
	original := submitScyllaCleanupV12Run(t, f, admission, runnerID, "recoverable-cleanup-original", "printf original-shell-proof", "")
	follower := submitScyllaCleanupV12Run(t, f, admission, runnerID, "recoverable-cleanup-follower",
		"printf follower > follower-started\nwhile [ ! -f continue-follower ]; do /bin/sleep 0.05; done\n", "")
	worker := startScyllaExecutionWorkerProcess(t, f, execution)
	instances, err := scylladb.OpenEngineInstancesRepo(f.ctx, f.writer, f.keyspace)
	if err != nil {
		t.Fatal(err)
	}
	worker.ready(t, f.ctx, instances)

	var dropped interceptedCleanup
	select {
	case dropped = <-blocked:
	case err := <-stopped:
		t.Fatalf("original Runner exited before the cleanup fault: %v", err)
	case <-f.ctx.Done():
		t.Fatal("real Runner did not send the first cleanup receipt")
	}
	if dropped.err != nil || dropped.outputs == nil || !domain.ValidRunnerWorkspaceIdentity(dropped.outputs.WorkspaceCleanupWitness) {
		t.Fatalf("first process did not produce a durable cleanup witness: %v", dropped.err)
	}
	if _, err := os.Lstat(filepath.Join(workspace, "runs", original.ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("original physical workspace still exists: %v", err)
	}
	before, found, err := f.runs.ReadFixedRunAdmission(f.ctx, original.ID)
	task, taskFound := f.tasks.RunnerTask(dropped.id)
	if err != nil || !found || before.State != scylladb.FixedAdmissionHeld || !taskFound || task.Attempt != 1 ||
		task.Status != domain.RunnerTaskRunning || task.RunID != original.ID || task.RunnerID != runnerID ||
		task.WorkspaceCleanupGeneration <= 0 || task.ExpectedWorkspaceIdentity != dropped.outputs.WorkspaceIdentity {
		t.Fatalf("intercepted receipt reached Scylla or lost its original fence: %v", err)
	}
	requireScyllaCleanupV12Load(t, f, queue, runnerID, 1, 1)
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := <-stopped; err == nil {
		t.Fatal("first Runner exited without the injected crash")
	}
	// Shorten the isolated fixture's original lease only after the Runner is
	// dead. Requeue, retry, confirmation and release use production code.
	update := fmt.Sprintf(`UPDATE "%s".mantis_execution_runner_tasks SET lease_until_ms = ?
		WHERE task_id = ? AND cursor = 0 IF task_status = ? AND runner_id = ? AND attempt = ?`, f.keyspace)
	applied, err := f.writer.QueryWithContext(f.ctx, update, time.Now().Add(-time.Minute).UnixMilli(), dropped.id,
		domain.RunnerTaskRunning, runnerID, 1).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).MapScanCAS(make(map[string]any))
	if err != nil || !applied {
		t.Fatalf("could not expire the exact abandoned lease: applied=%t %v", applied, err)
	}
	awaitMongoWorkbench(t, f.ctx, "Worker requeuing original cleanup after its lease", func() bool {
		task, found := f.tasks.RunnerTask(dropped.id)
		return found && task.Status == domain.RunnerTaskQueued && task.Attempt == 1
	})
	requireScyllaCleanupV12Load(t, f, queue, runnerID, 1, 1)
	_, restarted := startRunner("replacement-process")
	followerWorkspace := filepath.Join(workspace, "runs", follower.ID, "workspace")
	var after scylladb.FixedRunAdmission
	awaitMongoWorkbench(t, f.ctx, "restarted original Runner replays local proof and releases FIFO slot", func() bool {
		select {
		case err := <-restarted:
			t.Fatalf("restarted Runner exited: %v", err)
		default:
		}
		var found bool
		after, found, err = f.runs.ReadFixedRunAdmission(f.ctx, original.ID)
		if err != nil {
			t.Fatal(err)
		}
		_, markerErr := os.Lstat(filepath.Join(followerWorkspace, "follower-started"))
		return found && after.State == scylladb.FixedAdmissionReleased && markerErr == nil
	})
	recovered, found := f.tasks.RunnerTask(dropped.id)
	if !found || recovered.RunnerID != runnerID || recovered.Attempt != 2 || recovered.Status != domain.RunnerTaskSuccess ||
		recovered.Outputs == nil || recovered.Outputs.WorkspaceCleanupWitness != dropped.outputs.WorkspaceCleanupWitness ||
		recovered.Outputs.WorkspaceIdentity != dropped.outputs.WorkspaceIdentity || after.Ticket.Version != before.Ticket.Version+1 ||
		after.Ticket.Sequence != before.Ticket.Sequence || after.Ticket.Epoch != before.Ticket.Epoch {
		t.Fatal("recovery changed the original physical proof, Runner, or once-only slot release")
	}
	id, err := scylladb.FixedNativeScriptTaskID(original.ID, "shell", 1)
	if err != nil {
		t.Fatal(err)
	}
	script, found := f.tasks.RunnerTask(id)
	if !found || script.Attempt != 1 || script.Status != domain.RunnerTaskSuccess || !strings.Contains(script.Result, "original-shell-proof") {
		t.Fatalf("cleanup recovery did not retain the original script attempt: %+v", script)
	}
	requireScyllaCleanupV12Load(t, f, queue, runnerID, 1, 0)
	if err := os.WriteFile(filepath.Join(followerWorkspace, "continue-follower"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	awaitMongoWorkbench(t, f.ctx, "next Run settles after the one released slot", func() bool {
		current, found, err := f.runs.ReadFixedRunAdmission(f.ctx, follower.ID)
		return err == nil && found && current.State == scylladb.FixedAdmissionReleased
	})
}
