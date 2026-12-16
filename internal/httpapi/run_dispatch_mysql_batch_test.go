// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"

	"gorm.io/gorm"
)

func TestMySQLHTTPPinnedDispatchUsesBatch(t *testing.T) {
	dsn := os.Getenv("AGENTFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("AGENTFLOW_TEST_MYSQL_DSN is not set")
	}
	store, err := repo.Open(dsn)
	if err != nil {
		t.Fatalf("open disposable MySQL database failed (%T)", err)
	}
	t.Cleanup(store.Close)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "false")

	const ownerID = 1
	prefix := fmt.Sprintf("http-batch-%d", time.Now().UnixNano())
	projectID, runnerID, workflowID, sandboxID := prefix+"-project", prefix+"-runner", prefix+"-flow", prefix+"-sandbox"
	t.Cleanup(func() {
		runs := store.DB.Table("runs").Select("id").Where("quota_project_id = ?", projectID)
		for _, table := range []string{"run_nodes", "run_events"} {
			if err := store.DB.Table(table).Where("run_id IN (?)", runs).Delete(map[string]any{}).Error; err != nil {
				t.Errorf("cleanup %s: %v", table, err)
			}
		}
		for _, item := range []struct {
			table, column, value string
		}{
			{"run_dispatch_keys", "project_id", projectID},
			{"runs", "quota_project_id", projectID},
			{"run_admission_locks", "id", "runner:" + runnerID},
			{"runners", "id", runnerID},
			{"workflows", "id", workflowID},
			{"sandboxes", "id", sandboxID},
			{"projects", "id", projectID},
		} {
			if err := store.DB.Table(item.table).Where(item.column+" = ?", item.value).Delete(map[string]any{}).Error; err != nil {
				t.Errorf("cleanup %s: %v", item.table, err)
			}
		}
	})
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(store.PutProject(domain.Project{ID: projectID, Name: "HTTP batch project", OwnerID: ownerID}))
	check(store.PutRunner(domain.Runner{
		ID: runnerID, OwnerUserID: ownerID, Status: domain.RunnerStatusOnline, RunnerVersion: "99.0.0",
		NativeSandboxAvailable: true, OS: "darwin",
	}))
	check(store.SetRunnerSharedProjects(runnerID, ownerID, []string{projectID}))
	check(store.SetOwnedRunnerRunLimit(t.Context(), runnerID, ownerID, 0))
	check(store.PutSandbox(domain.SandboxProfile{
		ID: sandboxID, Name: "HTTP batch sandbox", ProjectID: projectID, Driver: domain.SandboxDriverNative,
	}))
	check(store.PutWorkflow(domain.WorkflowDefinition{
		ID: workflowID, Name: "HTTP batch flow", ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{{ID: "proof", Name: "Proof", Type: "script", ScriptLanguage: "shell", Script: "printf proof", MaxAttempts: 1}},
	}))

	eng := engine.New(store, runtime.NewManager(t.TempDir()))
	eng.ConfigureExecution("mysql-http-batch", "mysql-http-batch", 30*time.Second, false)
	handler := New(store, eng, tracker.NewService(), "", "")

	// Delay the first admission gate attempt so the simultaneous HTTP
	// requests can finish validation and queue behind it. The test checks
	// coverage and durability only. It has no latency assertion.
	delayed := false
	var firstGate sync.Mutex
	check(store.DB.Callback().Create().Before("gorm:create").Register("test:pinned_dispatch_batch_gate", func(tx *gorm.DB) {
		if tx.Statement.Table != "run_admission_locks" {
			return
		}
		firstGate.Lock()
		wait := !delayed
		delayed = true
		firstGate.Unlock()
		if wait {
			time.Sleep(150 * time.Millisecond)
		}
	}))

	const requests = 8
	type response struct {
		key string
		rec *httptest.ResponseRecorder
	}
	start := make(chan struct{})
	responses := make(chan response, requests)
	for i := range requests {
		key := fmt.Sprintf("d_http_%d", i)
		body := fmt.Sprintf(`{"projectId":%q,"workflowId":%q,"runnerId":%q,"input":"proof","dispatchKey":%q}`, projectID, workflowID, runnerID, key)
		go func() {
			<-start
			responses <- response{key: key, rec: doJSON(t, handler, http.MethodPost, "/api/runs/dispatch", body, nil)}
		}()
	}
	close(start)
	var grouped int
	for range requests {
		reply := <-responses
		rec := reply.rec
		var run domain.Run
		if rec.Code != http.StatusCreated || json.Unmarshal(rec.Body.Bytes(), &run) != nil || run.ID == "" {
			t.Fatalf("HTTP dispatch %s returned %d: %s", reply.key, rec.Code, rec.Body.String())
		}
		ec := run.ExecutionContext
		if !ec.ExecutionPinned || ec.ExecutionRunnerID != runnerID || ec.ExecutionPool != "" || ec.ExecutionMode != domain.ExecutionModeRunner {
			t.Fatalf("unexpected pinned execution context: %+v", ec)
		}
		stored, err := store.RunForDispatch(projectID, reply.key, "")
		if err != nil || stored.ID != run.ID || stored.Nodes["proof"] == nil {
			t.Fatalf("response %s lacks a persisted proof: id=%s err=%v", reply.key, stored.ID, err)
		}
		if run.AdmissionState != "held" || run.Nodes["proof"] == nil || run.Nodes["proof"].Status != "pending" ||
			len(run.Events) != 1 || run.Events[0].Type != "run.started" || run.Events[0].RunID != run.ID {
			t.Fatalf("HTTP dispatch lost its initial durable graph for %s", reply.key)
		}
		timing := strings.Join(rec.Header().Values("Server-Timing"), ",")
		if !strings.Contains(timing, "execution_dispatch_engine_finalize_mysql_state;dur=") {
			t.Fatalf("HTTP dispatch did not read the initial MySQL graph in one statement: %q", timing)
		}
		for _, stage := range []string{"wait", "bucket_lookup", "admission_lookup", "receipt_insert"} {
			if !strings.Contains(timing, "execution_dispatch_sql_batch_"+stage+";dur=") {
				t.Fatalf("ordinary pinned HTTP dispatch lacks MySQL batch %s timing: %q", stage, timing)
			}
		}
		if strings.Contains(timing, "execution_dispatch_sql_batch_persist;dur=") {
			grouped++
		}
	}
	if grouped < 2 {
		t.Fatalf("expected a multi-request SQL commit, grouped %d/%d HTTP requests", grouped, requests)
	}
}
