package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"mantis.local/mantis/hub"
)

func TestDispatchCommandPollsTheLinkedRunWithoutStartingItAgain(t *testing.T) {
	ctx := t.Context()
	store, err := hub.Open(filepath.Join(t.TempDir(), "hub.sqlite"), hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const ownerToken = "owner-smoke-for-runner-dispatch-tests"
	owner, err := store.Authenticate(ctx, ownerToken, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	tasks, err := store.Import(ctx, owner, hub.ImportInput{Project: "demo", Change: "bridge", Entries: []hub.ImportEntry{
		{Key: "one", Title: "Run this task", Fingerprint: strings.Repeat("a", 64)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "dispatcher"})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewHandler(store, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	h := httptest.NewServer(handler)
	t.Cleanup(h.Close)

	const platformToken = "different-loopforge-token"
	var started, polled atomic.Int64
	platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+platformToken {
			http.Error(w, "wrong token", 401)
			return
		}
		if r.Method == "POST" && r.URL.Path == "/api/runs" {
			var input map[string]string
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil || input["workflowId"] != "build" || input["projectId"] != "platform" ||
				!strings.Contains(input["input"], tasks[0].ID) || !strings.Contains(input["input"], tasks[0].Title) {
				t.Errorf("unexpected run input: %+v, %v", input, err)
				http.Error(w, "wrong run input", 400)
				return
			}
			started.Add(1)
			w.WriteHeader(201)
			_, _ = w.Write([]byte(`{"id":"run-fixture","status":"queued"}`))
			return
		}
		if r.Method == "GET" && r.URL.Path == "/api/runs/run-fixture" {
			polled.Add(1)
			_, _ = w.Write([]byte(`{"id":"run-fixture","status":"succeeded","executionContext":{"executionRunnerId":"runner-fixture"},"nodes":{"smoke":{"status":"succeeded","output":"runner stdout evidence"}}}`))
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(platform.Close)

	t.Setenv("MANTIS_TOKEN", agent.Token)
	t.Setenv("MANTIS_LOOPFORGE_TOKEN", platformToken)
	args := []string{"dispatch", "-url", h.URL, "-project", "demo", "-change", "bridge", "-request-id", "acceptance", "-loopforge-url", platform.URL, "-loopforge-project", "platform", "-workflow", "build"}
	for range 2 {
		if err := run(ctx, args); err != nil {
			t.Fatal(err)
		}
	}
	if started.Load() != 1 || polled.Load() != 1 {
		t.Fatalf("issued %d launches and %d status reads", started.Load(), polled.Load())
	}
	task, err := store.GetTask(ctx, owner, "demo", tasks[0].ID)
	if err != nil || task.Status != "review" || len(task.Notes) != 1 || !strings.Contains(task.Notes[0].Body, "runner stdout evidence") {
		t.Fatalf("result missing from original Hub task: %+v, %v", task, err)
	}
}

func TestLoopForgeReviewRequiresEvidenceOfRunnerAssignment(t *testing.T) {
	run := loopForgeRun{Status: "succeeded", Nodes: map[string]*loopForgeNode{"proof": {Status: "succeeded", Output: "local output"}}}
	status, result := run.outcome()
	if status != "failed" || !strings.Contains(result, "Runner assignment") {
		t.Fatalf("unassigned run was eligible for review: %s, %q", status, result)
	}
}
