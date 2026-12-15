// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

const boundGateReworkScript = `if [ ! -f report.txt ]; then
  printf 'first real Runner output\n' > report.txt
  printf 'original attempt log\n'
else
  IFS= read -r previous < report.txt
  [ "$previous" = 'first real Runner output' ] || exit 21
  feedback=''
  while IFS= read -r line; do
    case "$line" in 'repair the original result') feedback=present;; esac
  done < human-context.md
  [ "$feedback" = present ] || exit 22
  printf 'second real Runner output\n' > report.txt
  printf 'rework attempt log\n'
fi`

func TestScyllaNativeGateReworkThroughHTTPAndProductionRunner(t *testing.T) {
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
	if runner, ok := f.runners.Runner(runnerID); !ok || !runner.SupportsBoundScriptRework() {
		t.Fatal("real Runner binary did not advertise bound script rework")
	}
	const profileID, flowID, key = "native-rework-profile", "native-rework-flow", "native-rework-dispatch"
	call(http.MethodPut, "/api/sandboxes", domain.SandboxProfile{ID: profileID, ProjectID: scyllaRunnerProjectID,
		Name: "Native rework Shell", Driver: domain.SandboxDriverNative}, http.StatusOK, nil)
	workflow := domain.WorkflowDefinition{ID: flowID, ProjectID: scyllaRunnerProjectID, Name: "Shell with human rework", SandboxProfileID: profileID,
		Nodes: []domain.WorkflowNode{{ID: "shell", Type: "script", Script: boundGateReworkScript,
			ArtifactOutputs: []domain.ArtifactContract{{Name: "report", Path: "report.txt", Required: true}}},
			{ID: "review", Type: "approval", RejectTo: "shell", MaxReworks: 1}},
		Edges: []domain.WorkflowEdge{{ID: "to-review", Source: "shell", Target: "review", When: "success"}}}
	call(http.MethodPut, "/api/workflows", workflow, http.StatusOK, nil)
	call(http.MethodPost, "/api/workflows/"+flowID+"/publish", nil, http.StatusOK, nil)
	var run domain.Run
	dispatch := map[string]string{"workflowId": flowID, "projectId": scyllaRunnerProjectID, "runnerId": runnerID, "dispatchKey": key}
	call(http.MethodPost, "/api/runs/dispatch", dispatch, http.StatusCreated, &run)
	path := "/api/runs/" + run.ID
	worker := startScyllaExecutionWorkerProcess(t, f, execution)
	instances := requireNativeHTTPStore(t, func() (*scylladb.EngineInstancesRepo, error) {
		return scylladb.OpenEngineInstancesRepo(ctx, f.writer, f.keyspace)
	})
	worker.ready(t, ctx, instances)
	waiting := func(attempt int) domain.Run {
		t.Helper()
		var observed domain.Run
		awaitMongoWorkbench(t, ctx, fmt.Sprintf("real Worker publishes gate attempt %d", attempt), func() bool {
			realRunner.requireRunning(t)
			var found bool
			observed, found = f.runs.RunState(run.ID)
			if found && domain.TerminalRunStatus(observed.Status) {
				t.Fatalf("native rework became terminal before approval: %+v", observed.Nodes)
			}
			return found && observed.Status == "waiting" && observed.Nodes["review"] != nil && observed.Nodes["review"].Attempt == attempt
		})
		return observed
	}
	first := waiting(1)
	originalTaskID, _ := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
	original, found := f.tasks.RunnerTask(originalTaskID)
	originalClaim, claimFound, err := f.runs.ReadCurrentFixedWorkerClaim(ctx, run.ID)
	if err != nil || !claimFound || !found || original.Status != domain.RunnerTaskSuccess || original.Outputs == nil ||
		first.Nodes["shell"].Attempt != 1 || len(first.Artifacts) != 1 {
		t.Fatalf("first real Runner attempt did not settle into the gate: %v", err)
	}
	originalTicket, found, err := f.runs.ReadFixedRunAdmission(ctx, run.ID)
	if err != nil || !found || originalTicket.State != scylladb.FixedAdmissionHeld {
		t.Fatalf("first gate did not retain its Runner ticket: %v", err)
	}
	var oldLogs runstore.LogPage
	call(http.MethodGet, path+"/logs", nil, http.StatusOK, &oldLogs)
	// Stop the original Worker while no lease is held. The next Worker
	// must discover the return from the same held admission ticket.
	if err := worker.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-worker.done

	expected := &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1, ReworkCount: 0}
	req := domain.RejectRequest{NodeID: "review", TargetID: "shell", Reason: "repair the original result", Expected: expected}
	wrong := req
	wrong.TargetID = "review"
	call(http.MethodPost, path+"/reject", wrong, http.StatusBadRequest, nil)
	call(http.MethodPost, path+"/reject", domain.RejectRequest{NodeID: "review"}, http.StatusBadRequest, nil)
	scyllaRunnerRequest(t, ctx, client, api.URL, http.MethodPost, path+"/reject", req, nil, http.StatusUnauthorized, nil)
	payload, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	statuses := make(chan int, 2)
	start := make(chan struct{})
	for range 2 {
		go func() {
			<-start
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, api.URL+path+"/reject", bytes.NewReader(payload))
			if err != nil {
				statuses <- 0
				return
			}
			request.Header.Set("Authorization", headers["Authorization"])
			request.Header.Set("Content-Type", "application/json")
			response, err := client.Do(request)
			if err != nil {
				statuses <- 0
				return
			}
			defer response.Body.Close()
			body, _ := io.ReadAll(response.Body)
			t.Logf("concurrent rework returned %d: %s", response.StatusCode, body)
			statuses <- response.StatusCode
		}()
	}
	close(start)
	results := []int{<-statuses, <-statuses}
	slices.Sort(results)
	if !slices.Equal(results, []int{http.StatusOK, http.StatusConflict}) {
		t.Fatalf("one of two concurrent decisions must be stale: %v", results)
	}
	stale := scylladb.FixedWorkerLeaseFence{FirstClaim: originalClaim.Guard, WorkerID: originalClaim.WorkerID, Generation: originalClaim.Generation}
	if _, err := f.runs.ValidateCurrentFixedWorkerLease(ctx, stale); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("original Worker still owns the returned Shell: %v", err)
	}
	secondWorker := startScyllaExecutionWorkerProcess(t, f, execution)
	secondID := secondWorker.ready(t, ctx, instances)
	second := waiting(2)
	secondTaskID, _ := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 2)
	next, found := f.tasks.RunnerTask(secondTaskID)
	currentTicket, ticketFound, err := f.runs.ReadFixedRunAdmission(ctx, run.ID)
	if err != nil || !ticketFound || currentTicket.Ticket != originalTicket.Ticket ||
		!found || next.Status != domain.RunnerTaskSuccess || next.Attempt != 1 || next.RunID != run.ID || next.RunnerID != runnerID ||
		next.ID == originalTaskID || next.Action != domain.RunnerTaskActionReworkScript || next.Outputs == nil ||
		next.Outputs.WorkspaceIdentity != original.Outputs.WorkspaceIdentity || second.Generation <= originalClaim.Generation ||
		second.Nodes["shell"].Attempt != 2 || second.Nodes["shell"].ReworkCount != 1 || len(second.Artifacts) != 3 {
		t.Fatalf("new Runner work did not preserve the same Run, workspace, original evidence and admission: %v", err)
	}
	if body, err := os.ReadFile(filepath.Join(filepath.Dir(realRunner.logPath), "workspace", "runs", run.ID, "workspace", "report.txt")); err != nil ||
		string(body) != "second real Runner output\n" {
		t.Fatalf("the real successor Shell did not update the original workspace: %q %v", body, err)
	}
	for _, proof := range []struct {
		blob domain.ArtifactBlob
		want string
	}{
		{original.Outputs.FileBlobs["report.txt"], "first real Runner output\n"},
		{next.Outputs.FileBlobs["report.txt"], "second real Runner output\n"},
	} {
		_, contents, err := f.artifacts.OpenArtifactBlob(ctx, run.ID, proof.blob.ID)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(contents)
		contents.Close()
		if err != nil || string(body) != proof.want {
			t.Fatalf("historical Runner artifact changed: %q %v", body, err)
		}
	}
	var logs runstore.LogPage
	call(http.MethodGet, path+"/logs", nil, http.StatusOK, &logs)
	if !slices.ContainsFunc(oldLogs.Logs, func(log domain.LogRecord) bool {
		return strings.Contains(log.Body, "original attempt log") && log.Context.Attempt == 1 && slices.ContainsFunc(logs.Logs, func(other domain.LogRecord) bool {
			return other.ID == log.ID && other.Sequence == log.Sequence && other.Context.Attempt == 1
		})
	}) || !slices.ContainsFunc(logs.Logs, func(log domain.LogRecord) bool {
		return strings.Contains(log.Body, "rework attempt log") && log.Context.Attempt == 2 && log.Sequence > oldLogs.Sequence
	}) {
		t.Fatal("historical timeline lost original log identity or reassigned its sparse cursor")
	}
	var delta runstore.LogPage
	call(http.MethodGet, fmt.Sprintf("%s/logs?after=%d", path, oldLogs.Sequence), nil, http.StatusOK, &delta)
	if len(delta.Logs) == 0 || slices.ContainsFunc(delta.Logs, func(log domain.LogRecord) bool { return log.Context.Attempt != 2 }) {
		t.Fatal("strict-after cursor returned an old Runner attempt or missed the new output")
	}
	assertScyllaReworkRejectsChangedPriorTask(t, f, originalTaskID, func() {
		var reply map[string]json.RawMessage
		call(http.MethodGet, path+"/logs", nil, http.StatusBadRequest, &reply)
		var detail string
		if err := json.Unmarshal(reply["error"], &detail); err != nil ||
			detail != scylladb.ErrFixedNativeScriptConflict.Error() || len(reply) != 1 {
			t.Fatal("changed prior Runner task did not return only the authoritative error")
		}
	})
	call(http.MethodPost, path+"/approve", domain.HumanDecision{NodeID: "review", Expected: expected}, http.StatusConflict, nil)
	expected = &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 2, ReworkCount: 0}
	req.Expected = expected
	call(http.MethodPost, path+"/reject", req, http.StatusConflict, nil)
	call(http.MethodPost, path+"/approve", domain.HumanDecision{NodeID: "review", Expected: expected}, http.StatusOK, nil)
	awaitMongoWorkbench(t, ctx, "original admission releases once after new approval", func() bool {
		released, found, err := f.runs.ReadFixedRunAdmission(ctx, run.ID)
		return err == nil && found && released.State == scylladb.FixedAdmissionReleased &&
			released.Run.Nodes["review"].Approval != nil && released.Run.Nodes["review"].Approval.Attempt == 2 &&
			released.Ticket.Sequence == originalTicket.Ticket.Sequence
	})
	var replay domain.Run
	call(http.MethodPost, "/api/runs/dispatch", dispatch, http.StatusCreated, &replay)
	if replay.ID != run.ID || replay.Status != "succeeded" {
		t.Fatal("after rework the original dispatch key was not preserved")
	}
	t.Logf("real Worker %s reopened %s with retained Runner attempts %s and %s", secondID, run.ID, originalTaskID, secondTaskID)
}

func assertScyllaReworkRejectsChangedPriorTask(t *testing.T, f *scyllaRunnerHTTPFixture, taskID string, check func()) {
	t.Helper()
	table := fmt.Sprintf("%q.mantis_execution_runner_tasks", f.keyspace)
	var version int64
	if err := f.writer.QueryWithContext(f.ctx, "SELECT task_version FROM "+table+" WHERE task_id=? AND cursor=0", taskID).
		Consistency(gocql.LocalQuorum).Scan(&version); err != nil {
		t.Fatal(err)
	}
	change := func(from, to int64) {
		t.Helper()
		applied, err := f.writer.QueryWithContext(f.ctx, "UPDATE "+table+" SET task_version=? WHERE task_id=? AND cursor=0 IF task_version=?",
			to, taskID, from).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).
			DefaultTimestamp(false).MapScanCAS(make(map[string]any))
		if err != nil || !applied {
			t.Fatalf("could not change exact prior fixture task version: %t %v", applied, err)
		}
	}
	change(version, version+1)
	defer change(version+1, version)
	check()
}

func makeScyllaGateReworkAPI(t *testing.T, f *scyllaRunnerHTTPFixture) *httptest.Server {
	t.Helper()
	ctx, session, keyspace := f.ctx, f.writer, f.keyspace
	accounts := requireNativeHTTPStore(t, func() (*scylladb.AccountsRepo, error) {
		return scylladb.OpenAccountsRepo(ctx, session, keyspace)
	})
	tokens := requireNativeHTTPStore(t, func() (*scylladb.TokensRepo, error) {
		return scylladb.OpenTokensRepo(ctx, session, keyspace, accounts)
	})
	sandboxes := requireNativeHTTPStore(t, func() (*scylladb.SandboxRepo, error) {
		return scylladb.OpenSandboxRepo(ctx, session, keyspace)
	})
	assets := requireNativeHTTPStore(t, func() (*scylladb.AssetsRepo, error) {
		return scylladb.OpenAssetsRepo(ctx, session, keyspace, sandboxes)
	})
	credentials := requireNativeHTTPStore(t, func() (*scylladb.ProjectCredentialsRepo, error) {
		return scylladb.OpenProjectCredentialsRepo(ctx, session, keyspace, f.projects, accounts)
	})
	repositories := requireNativeHTTPStore(t, func() (*scylladb.RepositoriesRepo, error) {
		return scylladb.OpenRepositoriesRepo(ctx, session, keyspace, f.projects)
	})
	issues := requireNativeHTTPStore(t, func() (*scylladb.IssuesRepo, error) {
		return scylladb.OpenIssuesRepo(ctx, session, keyspace, f.projects, accounts)
	})
	artifacts := requireNativeHTTPStore(t, func() (*scylladb.ArtifactsRepo, error) {
		return scylladb.OpenArtifactsRepo(ctx, session, keyspace)
	})
	admission := requireNativeHTTPStore(t, func() (*scylladb.FixedAdmissionCoordinator, error) {
		return scylladb.OpenFixedAdmissionCoordinator(ctx, session, keyspace, f.runs, f.runners)
	})
	runs := requireNativeHTTPStore(t, func() (*scylladb.ExecutionRunHTTPRepo, error) {
		return scylladb.OpenExecutionRunHTTPRepo(f.runs, artifacts, f.tasks)
	})
	actions := requireNativeHTTPStore(t, func() (NativeFixedRunCommands, error) {
		return NewScyllaFixedRunCommands(f.runs, artifacts, admission, f.tasks, nil)
	})
	router, background, err := NewScyllaExecutionServer(ctx, ExecutionHTTPStorage{
		Runs: runs, Projects: f.projects, Accounts: accounts, Tokens: tokens, Workflows: f.workflows,
		Assets: assets, Sandboxes: sandboxes, Issues: issues, Repositories: repositories, ProjectCredentials: credentials,
	}, nativeHTTPRunnerStore{f.runners, f.tasks}, actions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(background.Stop)
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	return server
}
