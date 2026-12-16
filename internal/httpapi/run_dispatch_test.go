// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"

	"gorm.io/gorm"
)

func dispatchTestPlatform(t *testing.T) (*repo.Store, func(string) http.Handler) {
	t.Helper()
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	return store, dispatchTestHandlers(t, store)
}

func dispatchTestHandlers(t *testing.T, store *repo.Store) func(string) http.Handler {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "false")
	t.Cleanup(func() { store.Close() })
	if err := store.PutRunner(domain.Runner{ID: "dispatch-runner", OwnerUserID: 1, Status: domain.RunnerStatusOnline,
		RunnerVersion: "99.0.0", NativeSandboxAvailable: true, OS: "darwin"}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetRunnerSharedProjects("dispatch-runner", 1, []string{"platform"}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutWorkflow(domain.WorkflowDefinition{ID: "dispatch-flow", Name: "Dispatch fixture", ProjectID: "platform", SandboxProfileID: repo.TestNativeSandboxID,
		Nodes: []domain.WorkflowNode{{ID: "proof", Name: "Proof", Type: "script", ScriptLanguage: "shell", Script: "printf proof", MaxAttempts: 1}}}); err != nil {
		t.Fatal(err)
	}
	return func(instance string) http.Handler {
		eng := engine.New(store, runtime.NewManager(t.TempDir()))
		eng.ConfigureExecution(instance, instance, 30*time.Second, false)
		return New(store, eng, tracker.NewService(), "", "")
	}
}

func TestDispatchRun_ReportsSQLTimingOnlyForNewDispatch(t *testing.T) {
	store, platform := dispatchTestPlatform(t)
	handler := platform("sql-timing")
	var eventReads, runnerReads atomic.Int32
	if err := store.DB.Callback().Query().After("gorm:query").Register("count_dispatch_reads", func(tx *gorm.DB) {
		if tx.Statement.Table == "run_events" {
			eventReads.Add(1)
		}
		// Full Runner reads load runtime and credential metadata. Admission's
		// separate, narrower read of quota fields must remain in place.
		if tx.Statement.Table == "runners" && len(tx.Statement.Selects) == 0 {
			runnerReads.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}
	const path = "/api/runs/dispatch"
	first := doJSON(t, handler, http.MethodPost, path, dispatchTestPayload, nil)
	if first.Code != http.StatusCreated {
		t.Fatalf("new dispatch: %d %s", first.Code, first.Body.String())
	}
	if got := eventReads.Load(); got != 1 {
		t.Fatalf("dispatch without subscribers should read the committed run once, got %d event queries", got)
	}
	if got := runnerReads.Load(); got != 1 {
		t.Fatalf("script-only dispatch should load full Runner metadata once for HTTP authorization, got %d queries", got)
	}
	timing := strings.Join(first.Header().Values("Server-Timing"), ",")
	for _, stage := range []string{"execution_system", "execution_authentication", "execution_dispatch_command",
		"execution_dispatch_project", "execution_dispatch_workflow", "execution_dispatch_writer",
		"execution_dispatch_replay_lookup", "execution_dispatch_target",
		"execution_dispatch_engine_prepare", "execution_dispatch_engine_finalize",
		"execution_dispatch_sql_begin", "execution_dispatch_sql_prepare", "execution_dispatch_sql_project",
		"execution_dispatch_sql_persist", "execution_dispatch_sql_finish"} {
		if strings.Count(timing, stage+";dur=") != 1 {
			t.Fatalf("expected one %s in %q", stage, timing)
		}
	}
	replay := doJSON(t, handler, http.MethodPost, path, dispatchTestPayload, nil)
	timing = strings.Join(replay.Header().Values("Server-Timing"), ",")
	if replay.Code != http.StatusCreated || !strings.Contains(timing, "execution_system;dur=") ||
		strings.Contains(timing, "execution_dispatch_sql_") || strings.Contains(timing, "execution_dispatch_engine_finalize") {
		t.Fatalf("idempotent replay: %d %s timing %q", replay.Code, replay.Body.String(), timing)
	}
}

func TestDispatchRun_ReplaysOriginal_WhenRunnerGoesOffline(t *testing.T) {
	// given
	store, platform := dispatchTestPlatform(t)
	first := doJSON(t, platform("before"), http.MethodPost, "/api/runs", dispatchTestPayload, nil)
	var original domain.Run
	if err := json.Unmarshal(first.Body.Bytes(), &original); err != nil || first.Code != http.StatusCreated || original.ID == "" {
		t.Fatalf("original run: %d %s (%v)", first.Code, first.Body.String(), err)
	}
	runner, present := store.Runner("dispatch-runner")
	if !present {
		t.Fatal("test runner is missing")
	}
	runner.Status = domain.RunnerStatusOffline
	if err := store.PutRunner(runner); err != nil {
		t.Fatal(err)
	}

	// when
	replayed := doJSON(t, platform("after"), http.MethodPost, "/api/runs", dispatchTestPayload, nil)

	// then
	var run domain.Run
	if err := json.Unmarshal(replayed.Body.Bytes(), &run); err != nil || replayed.Code != http.StatusCreated || run.ID != original.ID {
		t.Fatalf("wanted run %s after restart, received %d %s (%v)", original.ID, replayed.Code, replayed.Body.String(), err)
	}
}

func TestDispatchRun_RejectsReplay_WhenInputIsChanged(t *testing.T) {
	// given
	store, platform := dispatchTestPlatform(t)
	h := platform("conflict")
	if rec := doJSON(t, h, http.MethodPost, "/api/runs", dispatchTestPayload, nil); rec.Code != http.StatusCreated {
		t.Fatalf("original run: %d %s", rec.Code, rec.Body.String())
	}

	// when
	rec := doJSON(t, h, http.MethodPost, "/api/runs", strings.Replace(dispatchTestPayload, "fixed fixture", "changed input", 1), nil)

	// then
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), `"code":"dispatch_conflict"`) {
		t.Fatalf("expected dispatch conflict: %d %s", rec.Code, rec.Body.String())
	}
	runs, err := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: "platform"}, "")
	if err != nil || len(runs) != 1 {
		t.Fatalf("expected one run after conflict, got %d, err=%v", len(runs), err)
	}
}

func TestDispatchLookup_ScopesTheRun_ToAuthorizedProjectReaders(t *testing.T) {
	// given
	store, platform := dispatchTestPlatform(t)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "mantis-dispatch-api-test-session")
	owner, ok := store.UserByLoginName("demo-owner")
	if !ok {
		t.Fatal("test project owner is missing")
	}
	for _, user := range []domain.User{{ID: 2, LoginName: "dispatch-viewer"}, {ID: 3, LoginName: "dispatch-outsider"}} {
		if err := store.PutUser(user); err != nil {
			t.Fatal(err)
		}
	}
	project, ok := store.Project("platform")
	if !ok {
		t.Fatal("test project is missing")
	}
	project.Members = append(project.Members, domain.ProjectMember{UserID: 2, Role: "viewer"})
	if err := store.PutProject(project); err != nil {
		t.Fatal(err)
	}
	if err := store.PutProject(domain.Project{ID: "other", Key: "OTHER", Name: "Other", OwnerID: owner.ID}); err != nil {
		t.Fatal(err)
	}
	h := platform("lookup")
	first := doJSONAsUser(t, h, owner, http.MethodPost, "/api/runs", dispatchTestPayload)
	var original domain.Run
	if err := json.Unmarshal(first.Body.Bytes(), &original); err != nil || first.Code != http.StatusCreated || original.ID == "" {
		t.Fatalf("original run: %d %s (%v)", first.Code, first.Body.String(), err)
	}
	const lookup = "/api/runs/by-dispatch-key/d_concurrent?projectId="
	for _, tc := range []struct {
		name, login, project string
		status               int
	}{
		{"authorized viewer", "dispatch-viewer", "platform", http.StatusOK},
		{"outsider", "dispatch-outsider", "platform", http.StatusForbidden},
		{"wrong project", "demo-owner", "other", http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			user, exists := store.UserByLoginName(tc.login)
			if !exists {
				t.Fatal("test user is missing")
			}
			// when
			rec := doJSONAsUser(t, h, user, http.MethodGet, lookup+tc.project, "")
			// then
			if rec.Code != tc.status || strings.Contains(rec.Body.String(), original.ID) != (tc.status == http.StatusOK) {
				t.Fatalf("expected %d for %s, got %d %s", tc.status, tc.name, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestDispatchRun_PreservesLegacyCreation_WhenNoKeyIsSent(t *testing.T) {
	// given
	_, platform := dispatchTestPlatform(t)
	h := platform("legacy")
	payload := `{"projectId":"platform","workflowId":"dispatch-flow","input":"legacy fixture"}`
	// when
	var ids []string
	for range 2 {
		rec := doJSON(t, h, http.MethodPost, "/api/runs", payload, nil)
		var run domain.Run
		if err := json.Unmarshal(rec.Body.Bytes(), &run); err != nil || rec.Code != http.StatusCreated || run.ID == "" {
			t.Fatalf("legacy run: %d %s (%v)", rec.Code, rec.Body.String(), err)
		}
		ids = append(ids, run.ID)
	}
	// then
	if ids[0] == ids[1] {
		t.Fatalf("keyless calls unexpectedly share run %s", ids[0])
	}
}

const dispatchTestPayload = `{"projectId":"platform","workflowId":"dispatch-flow","runnerId":"dispatch-runner","input":"fixed fixture","dispatchKey":"d_concurrent"}`

func TestDispatchSeal_PreventsCreation_WhenNoRunHasCommitted(t *testing.T) {
	// given
	store, platform := dispatchTestPlatform(t)
	h := platform("seal")
	// when
	rec := doJSON(t, h, http.MethodPost, "/api/runs/dispatch/d_concurrent/seal?projectId=platform", "", nil)
	// then
	if rec.Code != http.StatusGone || !strings.Contains(rec.Body.String(), `"code":"dispatch_key_sealed"`) {
		t.Fatalf("expected stable proof that the key cannot create a run: %d %s", rec.Code, rec.Body.String())
	}
	for range 2 {
		created := doJSON(t, h, http.MethodPost, "/api/runs/dispatch", dispatchTestPayload, nil)
		if created.Code != http.StatusGone || !strings.Contains(created.Body.String(), `"code":"dispatch_key_sealed"`) {
			t.Fatalf("sealed key could still start a run: %d %s", created.Code, created.Body.String())
		}
	}
	runs, err := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: "platform"}, "")
	if err != nil || len(runs) != 0 {
		t.Fatalf("sealed key published work: %+v (%v)", runs, err)
	}
}

func TestDispatchLookup_KeepsExecutionUnconfirmed_WhenRunnerLeaseExpiredWithoutReply(t *testing.T) {
	// given
	store, platform := dispatchTestPlatform(t)
	h := platform("unknown-runner")
	created := doJSON(t, h, http.MethodPost, "/api/runs/dispatch", dispatchTestPayload, nil)
	var createdRun domain.Run
	if err := json.Unmarshal(created.Body.Bytes(), &createdRun); err != nil || created.Code != http.StatusCreated || createdRun.ID == "" {
		t.Fatalf("start fixture: HTTP %d %s (%v)", created.Code, created.Body.String(), err)
	}
	run, exists := store.RunState(createdRun.ID)
	if !exists {
		t.Fatal("run is missing")
	}
	run.Status = "failed"
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	if err := store.PutRunnerTask(domain.RunnerTask{ID: "unknown", RunID: run.ID, Provider: "terminal", Status: domain.RunnerTaskFailed, Error: "lease expired"}); err != nil {
		t.Fatal(err)
	}
	// when
	rec := doJSON(t, h, http.MethodGet, "/api/runs/by-dispatch-key/d_concurrent?projectId=platform", "", nil)
	// then
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"dispatchSettled":false`) {
		t.Fatalf("runner lease expiration alone was accepted as stopped: HTTP %d %s", rec.Code, rec.Body.String())
	}
}

func TestDispatchedRun_RemainsTerminal_WhenPlatformAttemptsInPlaceRestart(t *testing.T) {
	// given
	store, platform := dispatchTestPlatform(t)
	h := platform("closed-run")
	created := doJSON(t, h, http.MethodPost, "/api/runs/dispatch", dispatchTestPayload, nil)
	var run domain.Run
	if err := json.Unmarshal(created.Body.Bytes(), &run); err != nil || created.Code != http.StatusCreated {
		t.Fatalf("start fixture: HTTP %d %s (%v)", created.Code, created.Body.String(), err)
	}
	run.Status = "failed"
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	// when
	run.Status = "running"
	err := store.PutRun(run)
	// then
	if err == nil || !strings.Contains(err.Error(), "dispatch") {
		t.Fatalf("platform reopened a terminal dispatch in place: %v", err)
	}
	current, ok := store.RunState(run.ID)
	if !ok || current.Status != "failed" {
		t.Fatalf("terminal dispatch changed: %+v", current)
	}
	child := domain.Run{ID: "detached-child", Status: "failed", ExecutionContext: domain.TelemetryContext{ParentRunID: run.ID}}
	if err := store.PutRun(child); err != nil {
		t.Fatal(err)
	}
	child.Status = "running"
	if err := store.PutRun(child); err == nil || !strings.Contains(err.Error(), "dispatch") {
		t.Fatalf("a detached child of a terminal dispatch could restart: %v", err)
	}
}

func TestDispatchRun_OneRun_WhenTwoPlatformInstancesSubmitSameKey(t *testing.T) {
	store, platform := dispatchTestPlatform(t)
	testConcurrentPlatformDispatch(t, store, platform)
}

func TestPostgresConcurrentPlatformDispatch(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_DISPATCH_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_DISPATCH_DSN to a fresh PostgreSQL execution fixture")
	}
	store, err := repo.OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	testConcurrentPlatformDispatch(t, store, dispatchTestHandlers(t, store))
}

func testConcurrentPlatformDispatch(t *testing.T, store *repo.Store, platform func(string) http.Handler) {
	t.Helper()
	// given
	a, b := platform("dispatch-a"), platform("dispatch-b")
	start := make(chan struct{})
	responses := make(chan *httptest.ResponseRecorder, 2)
	// when
	for _, instance := range []http.Handler{a, b} {
		go func(h http.Handler) {
			<-start
			responses <- doJSON(t, h, http.MethodPost, "/api/runs/dispatch", dispatchTestPayload, nil)
		}(instance)
	}
	close(start)
	// then
	var id string
	for range 2 {
		rec := <-responses
		var response domain.Run
		if rec.Code != http.StatusCreated || json.Unmarshal(rec.Body.Bytes(), &response) != nil || response.ID == "" {
			t.Fatalf("create returned %d: %s", rec.Code, rec.Body.String())
		}
		if id != "" && id != response.ID {
			t.Fatalf("same dispatch returned two runs: %s and %s", id, response.ID)
		}
		id = response.ID
	}
	runs, err := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: "platform"}, "")
	if err != nil || len(runs) != 1 || runs[0].ID != id {
		t.Fatalf("expected one durable, Worker-visible run (%s), got %+v, err=%v", id, runs, err)
	}
}

func TestDispatchRun_DistinctKeysAcrossPlatformInstances(t *testing.T) {
	store, platform := dispatchTestPlatform(t)
	instances := []http.Handler{platform("dispatch-a"), platform("dispatch-b")}
	const path = "/api/runs/dispatch"
	payloads := []string{dispatchTestPayload, strings.Replace(dispatchTestPayload, "d_concurrent", "d_other", 1)}
	start := make(chan struct{})
	responses := make([]chan *httptest.ResponseRecorder, len(instances))
	for i, h := range instances {
		responses[i] = make(chan *httptest.ResponseRecorder, 1)
		go func() {
			<-start
			responses[i] <- doJSON(t, h, http.MethodPost, path, payloads[i], nil)
		}()
	}
	close(start)
	readID := func(rec *httptest.ResponseRecorder) string {
		t.Helper()
		var run domain.Run
		if rec.Code != http.StatusCreated || json.Unmarshal(rec.Body.Bytes(), &run) != nil || run.ID == "" {
			t.Fatalf("dispatch returned %d: %s", rec.Code, rec.Body)
		}
		return run.ID
	}
	ids := []string{readID(<-responses[0]), readID(<-responses[1])}
	if ids[0] == ids[1] {
		t.Fatalf("distinct keys shared %q", ids[0])
	}
	for i, id := range ids {
		if got := readID(doJSON(t, instances[1-i], http.MethodPost, path, payloads[i], nil)); got != id {
			t.Fatalf("cross-instance replay returned %q, want %q", got, id)
		}
		run, ok := store.RunState(id)
		if !ok || run.ExecutionContext.RunID != id || run.ExecutionContext.TraceID != id {
			t.Fatalf("persisted run and trace disagree for %q", id)
		}
	}
	runs, err := store.RunSummariesFor(domain.AnalyticsFilter{ProjectID: "platform"}, "")
	if err != nil || len(runs) != 2 {
		t.Fatalf("distinct keys and replays left %d runs: %v", len(runs), err)
	}
}
