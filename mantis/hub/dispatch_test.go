package hub_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mantis.local/mantis/hub"
)

const dispatchOwner = "owner-test-token-for-dispatch-acceptance"

func TestProjectExecutionView_ShowsProjectRunWithoutExposingOtherProjects(t *testing.T) {
	// given
	f := newDispatchFixture(t)
	f.bind(t, "runner-one", true)
	var job hub.Dispatch
	f.request(t, "POST", "/dispatches/reserve", f.token, dispatchRequest("execution-link"), http.StatusOK, &job)
	f.request(t, "POST", "/dispatches/update", f.token, hub.DispatchUpdate{Project: "demo", RequestID: "execution-link", RunID: "run-demo", Status: "running"}, http.StatusOK, nil)
	f.request(t, "POST", "/projects", dispatchOwner, hub.Project{ID: "unrelated"}, http.StatusOK, nil)
	var other hub.IssuedAgent
	f.request(t, "POST", "/agents", dispatchOwner, hub.AgentInput{Project: "unrelated", Name: "Outside agent", Scope: "read"}, http.StatusOK, &other)
	// when
	var view []struct {
		TaskID string `json:"task_id"`
		RunURL string `json:"run_url"`
	}
	f.request(t, "GET", "/projects/demo/dispatches", f.token, nil, http.StatusOK, &view)
	// then
	if len(view) != 1 || view[0].TaskID != job.TaskID || view[0].RunURL != "https://loopforge.example/#/runs/run-demo" {
		t.Fatalf("missing authorized run navigation: %+v", view)
	}
	f.request(t, "GET", "/projects/demo/dispatches", other.Token, nil, http.StatusForbidden, nil)
}

func TestExecutionProjects_ReturnsOnlyEnabledMappingsWithinProject(t *testing.T) {
	f := newDispatchFixture(t)
	f.bind(t, "runner-one", true)
	f.request(t, "POST", "/dispatches/bindings", dispatchOwner, hub.DispatchBinding{
		Project: "demo", BaseURL: "https://loopforge.example", PlatformProject: "platform-demo", WorkflowID: "second", RunnerID: "runner-one", Enabled: true,
	}, http.StatusOK, nil)
	f.request(t, "POST", "/dispatches/bindings", dispatchOwner, hub.DispatchBinding{
		Project: "demo", BaseURL: "https://loopforge.example", PlatformProject: "disabled", WorkflowID: "build", RunnerID: "runner-one", Enabled: false,
	}, http.StatusOK, nil)
	var viewer hub.IssuedAgent
	f.request(t, "POST", "/agents", dispatchOwner, hub.AgentInput{Project: "demo", Name: "Viewer", Scope: "read"}, http.StatusOK, &viewer)
	var mappings []hub.ExecutionProject
	f.request(t, "GET", "/projects/demo/execution-projects", viewer.Token, nil, http.StatusOK, &mappings)
	if len(mappings) != 1 || mappings[0].BaseURL != "https://loopforge.example" || mappings[0].PlatformProject != "platform-demo" {
		t.Fatalf("unexpected execution mappings: %+v", mappings)
	}
	f.request(t, "GET", "/projects/other/execution-projects", viewer.Token, nil, http.StatusForbidden, nil)
}

func TestDispatch_ReservesTheSelectedTask_InsteadOfTheNextTask(t *testing.T) {
	// given
	f := newDispatchFixture(t)
	binding := f.bind(t, "runner-one", true)
	var additional []hub.Task
	f.request(t, "POST", "/openspec/import", dispatchOwner, hub.ImportInput{Project: "demo", Change: "z-selected", Entries: []hub.ImportEntry{
		{Key: "selected", Title: "Selected from the task panel", Fingerprint: strings.Repeat("b", 64)},
	}}, 200, &additional)
	in := dispatchRequest("selected-task")
	delete(in, "change")
	request := map[string]any{"task_id": additional[0].ID, "binding_id": binding.ID, "binding_version": binding.Version}
	for key, value := range in {
		request[key] = value
	}

	// when
	var reserved hub.Dispatch
	request["binding_version"] = binding.Version + 1
	f.request(t, "POST", "/dispatches/reserve", f.token, request, 409, nil)
	request["binding_version"] = binding.Version
	f.request(t, "POST", "/dispatches/reserve", f.token, request, 200, &reserved)
	// then
	if reserved.TaskID != additional[0].ID {
		t.Fatalf("dispatch reserved %s instead of %s", reserved.TaskID, additional[0].ID)
	}
}

func TestTaskDispatchView_ReturnsTerminalEvidenceAndProjectScopedActions(t *testing.T) {
	// given
	f := newDispatchFixture(t)
	f.bind(t, "runner-one", true)
	var reserved hub.Dispatch
	f.request(t, "POST", "/dispatches/reserve", f.token, dispatchRequest("proof-view"), 200, &reserved)
	for _, status := range []string{"running", "cancelled"} {
		f.request(t, "POST", "/dispatches/update", f.token, hub.DispatchUpdate{Project: "demo", RequestID: "proof-view",
			RunID: "run-cancelled", Status: status, Result: "terminal fixture evidence"}, 200, nil)
	}
	// when
	var view hub.TaskDispatchView
	f.request(t, "GET", "/projects/demo/tasks/"+reserved.TaskID+"/dispatch", dispatchOwner, nil, 200, &view)
	// then
	if len(view.Targets) != 0 || view.Dispatch == nil || view.Dispatch.Status != "cancelled" ||
		view.Dispatch.RunURL != "https://loopforge.example/#/runs/run-cancelled" || !strings.Contains(view.Dispatch.Evidence, "terminal fixture evidence") {
		t.Fatalf("unexpected settled Owner view: %+v", view)
	}
}

func TestKeyedDispatch_BlocksAnotherClaim_WhenSubmissionLeaseExpires(t *testing.T) {
	// given
	f := newDispatchFixture(t)
	f.bind(t, "runner-one", true)
	ctx := t.Context()
	original, err := f.store.Authenticate(ctx, f.token, dispatchOwner)
	requireNoError(t, err)
	in := hub.DispatchInput{ClaimInput: hub.ClaimInput{Project: "demo", Change: "runner"}, RequestID: "pending",
		BaseURL: "https://loopforge.example", PlatformProject: "platform-demo", WorkflowID: "build"}
	pending, err := f.store.ReserveKeyedDispatch(ctx, original, in)
	requireNoError(t, err)
	if pending == nil || pending.Status != "submitting" {
		t.Fatalf("missing dispatch reservation: %+v", pending)
	}
	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	second, err := f.store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "second"})
	requireNoError(t, err)
	other, err := f.store.Authenticate(ctx, second.Token, dispatchOwner)
	requireNoError(t, err)
	f.now.Add(time.Hour.Milliseconds())

	// when
	claim, err := f.store.ClaimNext(ctx, other, hub.ClaimInput{Project: "demo"})
	// then
	requireNoError(t, err)
	if claim != nil {
		t.Fatalf("Agent claimed task %s while dispatch %s could still be running", claim.ID, pending.Key)
	}
	current, err := f.store.GetTask(ctx, owner, "demo", pending.TaskID)
	requireNoError(t, err)
	if current.Status != "doing" || current.Attempt != pending.Attempt {
		t.Fatalf("reaping closed or replaced the dispatch attempt: %+v", current)
	}
}

type dispatchFixture struct {
	store  *hub.Store
	server http.Handler
	token  string
	now    atomic.Int64
}

func newDispatchFixture(t *testing.T) *dispatchFixture {
	t.Helper()
	f := &dispatchFixture{}
	f.now.Store(time.Now().UnixMilli())
	var err error
	f.store, err = hub.Open(filepath.Join(t.TempDir(), "hub.sqlite"), hub.Options{Now: func() time.Time { return time.UnixMilli(f.now.Load()) }})
	requireNoError(t, err)
	t.Cleanup(func() { _ = f.store.Close() })
	ctx := context.Background()
	requireNoError(t, f.store.Init(ctx))
	owner, err := f.store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	_, err = f.store.CreateProject(ctx, owner, hub.Project{ID: "demo"})
	requireNoError(t, err)
	_, err = f.store.Import(ctx, owner, hub.ImportInput{Project: "demo", Change: "runner", Entries: []hub.ImportEntry{{Key: "one", Title: "Exercise the actual task", Fingerprint: strings.Repeat("a", 64)}}})
	requireNoError(t, err)
	agent, err := f.store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "dispatcher", Scope: "write"})
	requireNoError(t, err)
	f.token = agent.Token
	f.server, err = hub.NewHandler(f.store, dispatchOwner)
	requireNoError(t, err)
	return f
}

func (f *dispatchFixture) request(t *testing.T, method, path, token string, body any, status int, out any) {
	t.Helper()
	b, err := json.Marshal(body)
	requireNoError(t, err)
	req := httptest.NewRequest(method, hub.APIPrefix+path, bytes.NewReader(b))
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	f.server.ServeHTTP(rec, req)
	if rec.Code != status {
		t.Fatalf("%s %s returned %d, want %d: %s", method, path, rec.Code, status, rec.Body.String())
	}
	if out != nil {
		requireNoError(t, json.Unmarshal(rec.Body.Bytes(), out))
	}
}

func (f *dispatchFixture) bind(t *testing.T, runner string, enabled bool) hub.DispatchBinding {
	t.Helper()
	var result hub.DispatchBinding
	f.request(t, "POST", "/dispatches/bindings", dispatchOwner, hub.DispatchBinding{Project: "demo", BaseURL: "https://loopforge.example",
		PlatformProject: "platform-demo", WorkflowID: "build", RunnerID: runner, Enabled: enabled}, 200, &result)
	return result
}

func dispatchRequest(id string) map[string]string {
	return map[string]string{"project": "demo", "change": "runner", "request_id": id, "base_url": "https://loopforge.example", "workflow_id": "build", "platform_project": "platform-demo"}
}

func TestDispatchReservesOnceAndReconcilesOriginalTask(t *testing.T) {
	f := newDispatchFixture(t)
	f.bind(t, "runner-one", true)
	var first, duplicate struct {
		TaskID string `json:"task_id"`
		Start  bool   `json:"start"`
		RunID  string `json:"run_id"`
		Status string `json:"status"`
	}
	in := dispatchRequest("dispatch-1")
	f.request(t, "POST", "/dispatches/reserve", f.token, in, 200, &first)
	f.request(t, "POST", "/dispatches/reserve", f.token, in, 200, &duplicate)
	if first.TaskID == "" || first.Status != "submitting" || !first.Start || duplicate.Start || duplicate.TaskID != first.TaskID {
		t.Fatalf("reservation was not unique: %+v and %+v", first, duplicate)
	}
	update := map[string]string{"project": "demo", "request_id": "dispatch-1", "run_id": "run-real", "status": "running"}
	f.request(t, "POST", "/dispatches/update", f.token, update, 200, nil)
	f.request(t, "POST", "/dispatches/reserve", f.token, in, 200, &duplicate)
	if duplicate.RunID != "run-real" || duplicate.Start || duplicate.Status != "running" {
		t.Fatalf("resume did not use linked run: %+v", duplicate)
	}
	update["status"] = "succeeded"
	update["result"] = "actual output from the runner"
	f.request(t, "POST", "/dispatches/update", f.token, update, 200, nil)
	f.request(t, "POST", "/dispatches/update", f.token, update, 200, nil)
	var task hub.TaskDetail
	f.request(t, "GET", "/projects/demo/tasks/"+first.TaskID, f.token, nil, 200, &task)
	if task.ID != first.TaskID || task.Status != "review" || task.Attempt != 1 || len(task.Notes) != 1 ||
		!strings.Contains(task.Notes[0].Body, "actual output") || !strings.Contains(task.Notes[0].Body, "run-real") {
		t.Fatalf("unexpected task after reconcile: %+v", task)
	}
}

func TestDispatchRejectsLateEvidenceAfterTaskIsReclaimed(t *testing.T) {
	f := newDispatchFixture(t)
	f.bind(t, "runner-one", true)
	var old, current struct {
		TaskID  string `json:"task_id"`
		Attempt int    `json:"attempt"`
	}
	f.request(t, "POST", "/dispatches/reserve", f.token, dispatchRequest("old"), 200, &old)
	update := map[string]string{"project": "demo", "request_id": "old", "run_id": "old-run", "status": "running"}
	f.request(t, "POST", "/dispatches/update", f.token, update, 200, nil)

	f.now.Add((hub.DefaultLease + time.Second).Milliseconds())
	f.request(t, "POST", "/dispatches/reserve", f.token, dispatchRequest("new"), 200, &current)
	update["status"], update["result"] = "succeeded", "late output"
	var fault hub.Fault
	f.request(t, "POST", "/dispatches/update", f.token, update, 409, &fault)
	var task hub.TaskDetail
	f.request(t, "GET", "/projects/demo/tasks/"+current.TaskID, f.token, nil, 200, &task)
	if current.TaskID != old.TaskID || current.Attempt != old.Attempt+1 || fault.Code != "LEASE_LOST" ||
		task.Status != "doing" || task.Attempt != current.Attempt || len(task.Notes) != 1 || task.Notes[0].Kind != "lease_expired" {
		t.Fatalf("late output affected the new attempt: %+v, %+v, %+v", old, current, task)
	}
}

func TestDispatchLink_ResolvesAnOlderAttemptInsideItsProject(t *testing.T) {
	f := newDispatchFixture(t)
	f.bind(t, "runner-one", true)
	var original hub.Dispatch
	f.request(t, "POST", "/dispatches/reserve", f.token, dispatchRequest("original"), 200, &original)
	f.request(t, "POST", "/dispatches/update", f.token, hub.DispatchUpdate{
		Project: "demo", RequestID: "original", RunID: "run-original", Status: "running",
	}, 200, nil)
	f.now.Add((hub.DefaultLease + time.Second).Milliseconds())
	f.request(t, "POST", "/dispatches/reserve", f.token, dispatchRequest("replacement"), 200, nil)
	f.request(t, "POST", "/dispatches/update", f.token, hub.DispatchUpdate{
		Project: "demo", RequestID: "replacement", RunID: "run-replacement", Status: "running",
	}, 200, nil)

	var latest []hub.ProjectDispatchView
	f.request(t, "GET", "/projects/demo/dispatches", f.token, nil, 200, &latest)
	if len(latest) != 1 || latest[0].RequestID != "replacement" || latest[0].TaskID != original.TaskID {
		t.Fatalf("latest view did not advance to the replacement: %+v", latest)
	}
	var viewer hub.IssuedAgent
	f.request(t, "POST", "/agents", dispatchOwner, hub.AgentInput{Project: "demo", Name: "Viewer", Scope: "read"}, 200, &viewer)
	var link hub.DispatchLink
	f.request(t, "GET", "/projects/demo/dispatches/original", viewer.Token, nil, 200, &link)
	if link.TaskID != original.TaskID || link.RequestID != "original" || link.Attempt != original.Attempt ||
		link.RunID != "run-original" || link.RunURL != "https://loopforge.example/#/runs/run-original" ||
		link.PlatformProject != "platform-demo" {
		t.Fatalf("wrong historical receipt: %+v", link)
	}
	f.request(t, "GET", "/projects/demo/dispatches/missing", viewer.Token, nil, 404, nil)
	f.request(t, "GET", "/projects/other/dispatches/original", viewer.Token, nil, 403, nil)
	f.request(t, "POST", "/projects", dispatchOwner, hub.Project{ID: "other"}, 200, nil)
	f.request(t, "GET", "/projects/other/dispatches/original", dispatchOwner, nil, 404, nil)
}

func TestDispatchFailureBlocksAndKeepsEvidence(t *testing.T) {
	f := newDispatchFixture(t)
	f.bind(t, "runner-one", true)
	var d struct {
		TaskID string `json:"task_id"`
	}
	f.request(t, "POST", "/dispatches/reserve", f.token, dispatchRequest("fail"), 200, &d)
	update := map[string]string{"project": "demo", "request_id": "fail", "run_id": "bound", "status": "running"}
	f.request(t, "POST", "/dispatches/update", f.token, update, 200, nil)
	update["run_id"], update["status"] = "other", "succeeded"
	f.request(t, "POST", "/dispatches/update", f.token, update, 409, nil)
	update["run_id"], update["status"], update["result"] = "bound", "failed", "command returned exit code 7"
	f.request(t, "POST", "/dispatches/update", f.token, update, 200, nil)
	var task hub.TaskDetail
	f.request(t, "GET", "/projects/demo/tasks/"+d.TaskID, f.token, nil, 200, &task)
	if task.Status != "blocked" || task.ClaimedBy != "" || len(task.Notes) != 1 || !strings.Contains(task.Notes[0].Body, "exit code 7") {
		t.Fatalf("failed run evidence missing: %+v", task)
	}
}

func TestDispatchSchemaUpgradesAnExistingHub(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "v1.sqlite")
	requireNoError(t, os.WriteFile(path, nil, 0600))
	db, err := sql.Open("sqlite", path)
	requireNoError(t, err)
	v1, err := os.ReadFile("migrations/001_init.sql")
	requireNoError(t, err)
	_, err = db.ExecContext(ctx, string(v1))
	requireNoError(t, err)
	_, err = db.ExecContext(ctx, "INSERT INTO projects(id) VALUES('existing')")
	requireNoError(t, err)
	requireNoError(t, db.Close())
	store, err := hub.Open(path, hub.Options{})
	requireNoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	if store.Ready(ctx) == nil {
		t.Fatal("v1 database should require the explicit migration")
	}
	requireNoError(t, store.Init(ctx))
	requireNoError(t, store.Init(ctx))
	requireNoError(t, store.Ready(ctx))
	owner, err := store.Authenticate(ctx, dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	projects, err := store.Projects(ctx, owner)
	requireNoError(t, err)
	if len(projects) != 1 || projects[0].ID != "existing" {
		t.Fatalf("migration lost existing project: %+v", projects)
	}
}

func TestDispatch_RejectsUnboundTarget_BeforeClaimingTask(t *testing.T) {
	f := newDispatchFixture(t)
	f.request(t, "POST", "/dispatches/bindings", f.token, hub.DispatchBinding{
		Project: "demo", BaseURL: "https://loopforge.example", PlatformProject: "platform-demo",
		WorkflowID: "build", RunnerID: "runner-one", Enabled: true,
	}, http.StatusForbidden, nil)
	var denied hub.Fault
	f.request(t, "POST", "/dispatches/reserve", f.token, dispatchRequest("unbound"), http.StatusForbidden, &denied)
	if denied.Code != "FORBIDDEN" {
		t.Fatalf("unbound target returned %+v", denied)
	}
	var tasks []hub.Task
	f.request(t, "GET", "/projects/demo/tasks", f.token, nil, http.StatusOK, &tasks)
	if len(tasks) != 1 || tasks[0].Attempt != 0 || tasks[0].Status != "todo" {
		t.Fatalf("denied dispatch consumed a task lease: %+v", tasks)
	}
	var page hub.EventPage
	f.request(t, "GET", "/projects/demo/events", f.token, nil, http.StatusOK, &page)
	for _, e := range page.Items {
		if e.Kind == "dispatch_target_denied" {
			return
		}
	}
	t.Fatal("dispatch denial was not recorded")
}

func TestDispatch_PreservesPlacementAndInput_WhenBindingChanges(t *testing.T) {
	f := newDispatchFixture(t)
	initial := f.bind(t, "runner-one", true)
	in := dispatchRequest("pinned")
	var first hub.Dispatch
	f.request(t, "POST", "/dispatches/reserve", f.token, in, 200, &first)
	if first.Key == "" || first.Target == nil || first.Target.RunnerID != "runner-one" ||
		first.Target.Version != initial.Version || first.InputDigest == "" || !strings.Contains(first.Input, first.TaskID) {
		t.Fatalf("missing pinned placement or input: %+v", first)
	}
	replaced := f.bind(t, "runner-two", false)
	if replaced.ID != initial.ID || replaced.Version != initial.Version+1 {
		t.Fatalf("binding update did not keep identity and advance revision: %+v", replaced)
	}
	var replay hub.Dispatch
	f.request(t, "POST", "/dispatches/reserve", f.token, in, 200, &replay)
	if replay.Start || replay.Key != first.Key || replay.Target == nil || *replay.Target != *first.Target ||
		replay.Input != first.Input || replay.InputDigest != first.InputDigest || replay.Attempt != first.Attempt {
		t.Fatalf("replay changed the reservation: first %+v, replay %+v", first, replay)
	}
	f.request(t, "POST", "/dispatches/reserve", f.token, dispatchRequest("disabled"), 403, nil)
}
