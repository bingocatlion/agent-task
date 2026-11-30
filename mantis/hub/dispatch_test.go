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

func dispatchRequest(id string) map[string]string {
	return map[string]string{"project": "demo", "change": "runner", "request_id": id, "base_url": "https://loopforge.example", "workflow_id": "build", "platform_project": "platform-demo"}
}

func TestDispatchReservesOnceAndReconcilesOriginalTask(t *testing.T) {
	f := newDispatchFixture(t)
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

func TestDispatchFailureBlocksAndKeepsEvidence(t *testing.T) {
	f := newDispatchFixture(t)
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
