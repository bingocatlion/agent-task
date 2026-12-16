// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
)

func TestScyllaNativeChainThroughHTTPAndProductionRunner(t *testing.T) {
	execution := os.Getenv("MANTIS_EXECUTION_BIN")
	if execution == "" {
		t.Skip("set MANTIS_EXECUTION_BIN to the production execution binary")
	}
	runnerBinary := scyllaNativeRunnerBinary(t)
	f := newScyllaRunnerHTTPFixture(t)
	requireScyllaWorkerBinaryCatalog(t, f, execution)
	api := makeScyllaGateReworkAPI(t, f)
	ctx := f.ctx
	headers := map[string]string{"Authorization": "Bearer " + f.personalToken}
	client := &http.Client{Timeout: 8 * time.Second}
	call := func(method, path string, body any, status int, dst any) {
		t.Helper()
		scyllaRunnerRequest(t, ctx, client, api.URL, method, path, body, headers, status, dst)
	}
	var bind struct{ Code string }
	call(http.MethodPost, "/api/runners/bind-codes", nil, http.StatusOK, &bind)
	realRunner, runnerID := startBoundScyllaNativeRunner(t, ctx, runnerBinary, api.URL, bind.Code, f.runners, f.ownerID)
	f.grantRunnerProject(t, runnerID)
	if runner, ok := f.runners.Runner(runnerID); !ok || !runner.SupportsBoundScriptChain() {
		t.Fatal("real Runner binary did not advertise bound script chain")
	}
	const profileID, flowID, key = "native-chain-profile", "native-chain-flow", "native-chain-dispatch"
	call(http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: profileID, ProjectID: scyllaRunnerProjectID,
		Name: "Native chain Shell", Driver: domain.SandboxDriverNative}, http.StatusOK, nil)
	workflow := domain.WorkflowDefinition{ID: flowID, ProjectID: scyllaRunnerProjectID, Name: "Native chain", SandboxProfileID: profileID,
		Nodes: []domain.WorkflowNode{
			{ID: "build", Type: "script", Script: "printf 'once\\n' >> state.txt\nprintf 'build log\\n'", ArtifactOutputs: []domain.ArtifactContract{{Name: "state", Path: "state.txt", Required: true}}},
			{ID: "verify", Type: "script", Script: `while [ ! -f release ]; do /bin/sleep 0.05; done
[ ! -e human-context.md ] || exit 31
IFS= read -r line < state.txt
[ "$line" = once ] || exit 32
printf 'verify log\n'
printf 'done\n' > result.txt`, ArtifactOutputs: []domain.ArtifactContract{{Name: "result", Path: "result.txt", Required: true}}}},
		Edges: []domain.WorkflowEdge{{ID: "verify-build", Source: "build", Target: "verify", When: "success"}}}
	call(http.MethodPut, "/api/workflows", workflow, http.StatusOK, nil)
	call(http.MethodPost, "/api/workflows/"+flowID+"/publish", nil, http.StatusOK, nil)
	var run domain.Run
	dispatch := map[string]string{"workflowId": flowID, "projectId": scyllaRunnerProjectID, "runnerId": runnerID, "dispatchKey": key}
	call(http.MethodPost, "/api/runs/dispatch", dispatch, http.StatusCreated, &run)
	instances := requireNativeHTTPStore(t, func() (*scylladb.EngineInstancesRepo, error) {
		return scylladb.OpenEngineInstancesRepo(ctx, f.writer, f.keyspace)
	})
	worker := startScyllaExecutionWorkerProcess(t, f, execution)
	worker.ready(t, ctx, instances)
	var active domain.RunnerTask
	awaitMongoWorkbench(t, ctx, "second script started", func() bool {
		realRunner.requireRunning(t)
		worker.requireRunning(t)
		intent, found, err := f.runs.ReadFixedNativeScript(ctx, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !found || intent.Task.NodeID != "verify" {
			return false
		}
		active, found = f.tasks.RunnerTask(intent.Task.ID)
		return found && active.Status == domain.RunnerTaskRunning
	})
	held, ok, err := f.runs.ReadFixedRunAdmission(ctx, run.ID)
	if err != nil || !ok || held.State != scylladb.FixedAdmissionHeld || len(held.Run.Artifacts) != 1 || held.Run.Nodes["build"].Status != "succeeded" || active.Action != domain.RunnerTaskActionContinueScript || active.Invocation.HumanContext != "" {
		t.Fatalf("continuation lacked original proof: %v", err)
	}
	first, err := scylladb.BuildFixedNativeScriptTask(held.Run)
	if err != nil {
		t.Fatal(err)
	}
	original, found := f.tasks.RunnerTask(first.ID)
	if !found || original.Outputs == nil || original.Outputs.WorkspaceIdentity != active.ExpectedWorkspaceIdentity || original.Attempt != 1 {
		t.Fatal("workspace identity changed")
	}
	if err := worker.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-worker.done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	successor := startScyllaExecutionWorkerProcess(t, f, execution)
	secondID := successor.ready(t, ctx, instances)
	awaitMongoWorkbench(t, ctx, "successor owns original chain", func() bool {
		snapshot, ok, err := f.runs.ReadFixedRunAdmission(ctx, run.ID)
		return err == nil && ok && snapshot.Ticket == held.Ticket && snapshot.Run.Generation > held.Run.Generation && snapshot.Run.OwnerInstanceID == secondID
	})
	workspace := filepath.Join(filepath.Dir(realRunner.logPath), "workspace", "runs", run.ID, "workspace")
	if body, err := os.ReadFile(filepath.Join(workspace, "state.txt")); err != nil || string(body) != "once\n" {
		t.Fatalf("build ran more than once: %q %v", body, err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "release"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	awaitMongoWorkbench(t, ctx, "chain cleanup releases original ticket", func() bool {
		successor.requireRunning(t)
		snapshot, ok, err := f.runs.ReadFixedRunAdmission(ctx, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !ok || snapshot.State != scylladb.FixedAdmissionReleased {
			return false
		}
		if snapshot.Ticket.Sequence != held.Ticket.Sequence || snapshot.Run.Status != "succeeded" || len(snapshot.Run.Artifacts) != 2 || snapshot.Run.Artifacts[0].NodeID != "build" || snapshot.Run.Artifacts[1].NodeID != "verify" || snapshot.Run.WorkspaceCleanedAt.IsZero() {
			t.Fatal("incorrect chain result or cleanup")
		}
		return true
	})
	final, ok := f.tasks.RunnerTask(active.ID)
	if !ok || final.Attempt != 1 || final.StartedAt == nil || active.StartedAt == nil || !final.StartedAt.Equal(*active.StartedAt) || final.Outputs == nil || final.Outputs.WorkspaceIdentity != active.ExpectedWorkspaceIdentity {
		t.Fatal("successor replaced execution")
	}
	var logs runstore.LogPage
	call(http.MethodGet, "/api/runs/"+run.ID+"/logs", nil, http.StatusOK, &logs)
	var built, verified int64
	for _, log := range logs.Logs {
		if log.Context.Attempt != 1 {
			continue
		}
		if strings.Contains(log.Body, "build log") {
			built = log.Sequence
		}
		if strings.Contains(log.Body, "verify log") {
			verified = log.Sequence
		}
	}
	if built <= 0 || verified <= built {
		t.Fatal("missing ordered chain logs")
	}
	var replay domain.Run
	call(http.MethodPost, "/api/runs/dispatch", dispatch, http.StatusCreated, &replay)
	if replay.ID != run.ID || replay.Status != "succeeded" {
		t.Fatal("dispatch replay changed run")
	}
}
