package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage/sqlite"
)

func TestManagedDispatch_RecoversOriginalRun_WhenResponseIsLostAndHubReopens(t *testing.T) {
	testDispatchRecovery(t, "lost-create-response")
}

func TestManagedDispatch_RecoversOriginalRunInSameRequestAfterGatewayError(t *testing.T) {
	for _, stage := range []string{"gateway-create-response", "timeout-create-response", "empty-create-response", "partial-create-response"} {
		t.Run(stage, func(t *testing.T) { testDispatchRecovery(t, stage) })
	}
}

func TestStartLoopForgeRunDoesNotLinkAnUnprovenReceipt(t *testing.T) {
	const key = "d1_recovery-fixture"
	for _, tc := range []struct {
		name, body string
		status     int
		lookups    int32
	}{
		{name: "wrong workflow", body: `{"workflowId":"other"}`, status: http.StatusCreated},
		{name: "wrong project", body: `{"executionContext":{"projectId":"other"}}`, status: http.StatusCreated},
		{name: "wrong runner", body: `{"executionContext":{"executionRunnerId":"other"}}`, status: http.StatusCreated},
		{name: "different run ID", body: `{"id":"run-other"}`, status: http.StatusCreated, lookups: 1},
		{name: "explicit rejection", body: `{"code":"forbidden"}`, status: http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var starts, lookups atomic.Int32
			platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/api/runs/dispatch":
					starts.Add(1)
					w.WriteHeader(tc.status)
					if _, err := w.Write([]byte(tc.body)); err != nil {
						t.Error(err)
					}
				case r.Method == http.MethodGet && r.URL.Path == "/api/runs/by-dispatch-key/"+key && r.URL.Query().Get("projectId") == "platform":
					lookups.Add(1)
					if _, err := w.Write([]byte(`{"id":"run-original","workflowId":"build","executionContext":{"projectId":"platform","executionRunnerId":"test-runner"}}`)); err != nil {
						t.Error(err)
					}
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(platform.Close)
			client, err := newClient(platform.URL, "platform-token-fixture")
			if err != nil {
				t.Fatal(err)
			}
			input := hub.DispatchInput{BaseURL: platform.URL, PlatformProject: "platform", WorkflowID: "build"}
			dispatch := hub.Dispatch{Key: key, Target: &hub.DispatchBinding{
				BaseURL: platform.URL, PlatformProject: "platform", WorkflowID: "build", RunnerID: "test-runner",
			}}
			run, fromLookup, err := startLoopForgeRun(t.Context(), client, input, dispatch)
			if err == nil || run.ID != "" || fromLookup || starts.Load() != 1 || lookups.Load() != tc.lookups {
				t.Fatalf("linked an unproven receipt or sent an unexpected request: run=%+v from_lookup=%t starts=%d lookups=%d err=%v",
					run, fromLookup, starts.Load(), lookups.Load(), err)
			}
		})
	}
}

func TestManagedDispatch_RecoversAcrossOtherDurableBoundaries(t *testing.T) {
	for _, stage := range []string{"before-submit", "before-link", "after-link"} {
		t.Run(stage, func(t *testing.T) { testDispatchRecovery(t, stage) })
	}
}

func TestManagedDispatch_BackgroundResumesManualReservation_WhenHubReopens(t *testing.T) {
	testDispatchRecovery(t, "worker-restart")
}

func TestManagedDispatch_RecordsLateEvidence_WhenAgentIsRevokedDuringPoll(t *testing.T) {
	testDispatchRecovery(t, "revoked-during-poll")
}

func testDispatchRecovery(t *testing.T, stage string) {
	t.Helper()
	// given
	ctx := t.Context()
	db := filepath.Join(t.TempDir(), "hub.sqlite")
	store, err := hub.Open(db, hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const ownerToken = "test-owner-for-dispatch-crash-recovery"
	owner, err := store.Authenticate(ctx, ownerToken, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	tasks, err := store.Import(ctx, owner, hub.ImportInput{Project: "demo", Change: "bridge", Entries: []hub.ImportEntry{
		{Key: "one", Title: "Prove durable dispatch", Fingerprint: strings.Repeat("a", 64)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "dispatcher"})
	if err != nil {
		t.Fatal(err)
	}
	actor, err := store.Authenticate(ctx, agent.Token, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	var starts atomic.Int32
	var reads atomic.Int32
	var allowLookup atomic.Bool
	var acceptedKey atomic.Pointer[string]
	const runReply = `{"id":"run-original","workflowId":"build","status":"succeeded","dispatchSettled":true,"executionContext":{"projectId":"platform","executionRunnerId":"test-runner"},"nodes":{"proof":{"status":"succeeded","output":"original runner proof"}}}`
	platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "POST" && r.URL.Path == "/api/runs/dispatch":
			var request map[string]string
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("read platform request: %v", err)
				http.Error(w, "invalid request", 400)
				return
			}
			key := request["dispatchKey"]
			acceptedKey.Store(&key)
			starts.Add(1)
			switch stage {
			case "lost-create-response", "gateway-create-response":
				w.WriteHeader(http.StatusBadGateway) // The platform commit already happened.
				return
			case "timeout-create-response":
				w.WriteHeader(http.StatusRequestTimeout)
				return
			}
			body := runReply
			switch stage {
			case "empty-create-response":
				body = "null"
			case "partial-create-response":
				body = `{"id":"run-original","executionContext":{"projectId":"platform"}}`
			}
			w.WriteHeader(http.StatusCreated)
			if _, err := w.Write([]byte(body)); err != nil {
				t.Error(err)
			}
		case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/api/runs/by-dispatch-key/"):
			key := acceptedKey.Load()
			if key != nil && *key != "" && r.URL.Path == "/api/runs/by-dispatch-key/"+*key && r.URL.Query().Get("projectId") == "platform" {
				if stage == "lost-create-response" && !allowLookup.Load() {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				if _, err := w.Write([]byte(runReply)); err != nil {
					t.Error(err)
				}
				return
			}
			w.WriteHeader(http.StatusNotFound)
			if _, err := w.Write([]byte(`{"code":"dispatch_not_found"}`)); err != nil {
				t.Error(err)
			}
		case r.Method == "GET" && r.URL.Path == "/api/runs/run-original":
			if reads.Add(1) == 1 && stage == "after-link" {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			if stage == "revoked-during-poll" {
				if err := store.RevokeAgent(ctx, owner, agent.ID); err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
			}
			if _, err := w.Write([]byte(runReply)); err != nil {
				t.Error(err)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(platform.Close)
	if _, err := store.PutDispatchBinding(ctx, owner, hub.DispatchBinding{Project: "demo", BaseURL: platform.URL,
		PlatformProject: "platform", WorkflowID: "build", RunnerID: "test-runner", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	client, err := newClient(platform.URL, "platform-token-fixture")
	if err != nil {
		t.Fatal(err)
	}
	in := hub.DispatchInput{ClaimInput: hub.ClaimInput{Project: "demo", Change: "bridge"}, RequestID: "recover-exact-run",
		BaseURL: platform.URL, PlatformProject: "platform", WorkflowID: "build"}
	if stage == "revoked-during-poll" {
		observed, observeErr := managedDispatchStep(store, client)(ctx, actor, in)
		task, err := store.GetTask(ctx, owner, "demo", tasks[0].ID)
		if observeErr != nil || !observed.CancelRequested || !observed.ReleasePending || err != nil || task.Status != "doing" || len(task.Notes) != 1 || task.Notes[0].Kind != "runner_result_stale" ||
			!strings.Contains(task.Notes[0].Body, "original runner proof") {
			t.Fatalf("expected verified late evidence without advancing the task: %+v; request error=%v; task error=%v", task, observeErr, err)
		}
		return
	}
	var key string
	switch stage {
	case "gateway-create-response", "timeout-create-response", "empty-create-response", "partial-create-response":
		first, err := managedDispatchStep(store, client)(ctx, actor, in)
		if err != nil || first.Status != "succeeded" || first.RunID != "run-original" || starts.Load() != 1 {
			t.Fatalf("expected the original settled run in the first request: %+v, launches=%d, err=%v", first, starts.Load(), err)
		}
		key = first.Key
	case "lost-create-response":
		first, err := managedDispatchStep(store, client)(ctx, actor, in)
		if err != nil || first.Status != "unresolved" || starts.Load() != 1 {
			t.Fatalf("expected unresolved receipt after platform commit: %+v, launches=%d, err=%v", first, starts.Load(), err)
		}
		key = first.Key
	case "before-submit", "before-link", "worker-restart":
		reserved, err := store.ReserveKeyedDispatch(ctx, actor, in)
		if err != nil || reserved == nil || reserved.Status != "submitting" {
			t.Fatalf("expected a stored reservation, got %+v (%v)", reserved, err)
		}
		key = reserved.Key
		if stage == "before-link" {
			upstream, _, err := startLoopForgeRun(ctx, client, in, *reserved)
			if err != nil || upstream.ID != "run-original" || starts.Load() != 1 {
				t.Fatalf("expected successful reply before Hub links it: %+v, launches=%d, err=%v", upstream, starts.Load(), err)
			}
		}
	case "after-link":
		linked, err := managedDispatchStep(store, client)(ctx, actor, in)
		if err == nil || linked.Status != "running" || linked.RunID != "run-original" || starts.Load() != 1 {
			t.Fatalf("expected interruption polling the linked run: %+v, launches=%d, err=%v", linked, starts.Load(), err)
		}
		key = linked.Key
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := hub.Open(db, hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	store = reopened
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	allowLookup.Store(true)

	// when
	var recovered hub.Dispatch
	if stage == "worker-restart" {
		peer, openErr := hub.Open(db, hub.Options{})
		if openErr != nil {
			t.Fatal(openErr)
		}
		t.Cleanup(func() {
			if err := peer.Close(); err != nil {
				t.Error(err)
			}
		})
		var workers sync.WaitGroup
		for _, instance := range []*hub.Store{store, peer} {
			workers.Go(func() { automaticDispatchCycle(ctx, instance, client) })
		}
		workers.Wait()
		recovered, err = store.ResumeManualDispatch(ctx, actor, in.Project, in.RequestID)
	} else {
		recovered, err = managedDispatchStep(store, client)(ctx, actor, in)
	}

	// then
	if err != nil || recovered.Key != key || recovered.RunID != "run-original" || recovered.Status != "succeeded" || starts.Load() != 1 {
		t.Fatalf("expected the original run after restart: %+v, launches=%d, err=%v", recovered, starts.Load(), err)
	}
	task, err := store.GetTask(ctx, owner, "demo", tasks[0].ID)
	if err != nil || task.Status != "review" || len(task.Notes) != 1 || !strings.Contains(task.Notes[0].Body, "original runner proof") {
		t.Fatalf("expected one recovered result attached to the task: %+v, err=%v", task, err)
	}
}

func TestDispatchCommandPollsTheLinkedRunWithoutStartingItAgain(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	store, err := hub.Open(path, hub.Options{})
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

	const platformToken = "different-loopforge-token"
	const terminalReply = `{"id":"run-fixture","workflowId":"build","status":"succeeded","dispatchSettled":true,"executionContext":{"projectId":"platform","executionRunnerId":"runner-fixture"},"nodes":{"smoke":{"status":"succeeded","output":"runner stdout evidence"}}}`
	var started, polled atomic.Int64
	var accepted atomic.Pointer[string]
	platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+platformToken {
			http.Error(w, "wrong token", 401)
			return
		}
		if r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/api/runs/by-dispatch-key/") {
			if key := accepted.Load(); key != nil && r.URL.Path == "/api/runs/by-dispatch-key/"+*key {
				if _, err := w.Write([]byte(terminalReply)); err != nil {
					t.Error(err)
				}
				return
			}
			w.WriteHeader(http.StatusNotFound)
			if _, err := w.Write([]byte(`{"code":"dispatch_not_found"}`)); err != nil {
				t.Error(err)
			}
			return
		}
		if r.Method == "POST" && r.URL.Path == "/api/runs/dispatch" {
			var input map[string]string
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil || input["workflowId"] != "build" || input["projectId"] != "platform" || input["runnerId"] != "runner-fixture" ||
				!strings.Contains(input["input"], tasks[0].ID) || !strings.Contains(input["input"], tasks[0].Title) || input["dispatchKey"] == "" {
				t.Errorf("unexpected run input: %+v, %v", input, err)
				http.Error(w, "wrong run input", 400)
				return
			}
			key := input["dispatchKey"]
			accepted.Store(&key)
			started.Add(1)
			w.WriteHeader(201)
			if _, err := w.Write([]byte(`{"id":"run-fixture","workflowId":"build","status":"queued","executionContext":{"projectId":"platform","executionRunnerId":"runner-fixture"}}`)); err != nil {
				t.Error(err)
			}
			return
		}
		if r.Method == "GET" && r.URL.Path == "/api/runs/run-fixture" {
			polled.Add(1)
			if _, err := w.Write([]byte(terminalReply)); err != nil {
				t.Error(err)
			}
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(platform.Close)

	if _, err := store.PutDispatchBinding(ctx, owner, hub.DispatchBinding{Project: "demo", BaseURL: platform.URL,
		PlatformProject: "platform", WorkflowID: "build", RunnerID: "runner-fixture", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	client, err := newClient(platform.URL, platformToken)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewManagedHandler(store, ownerToken, managedDispatchStep(store, client), managedDispatchControl(store, client))
	if err != nil {
		t.Fatal(err)
	}
	var submissions atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reply := httptest.NewRecorder()
		handler.ServeHTTP(reply, r)
		if r.URL.Path == hub.APIPrefix+"/dispatches/submit" && reply.Code == http.StatusOK {
			switch submissions.Add(1) {
			case 1:
				http.Error(w, "response lost after the Hub committed", http.StatusBadGateway)
				return
			case 3:
				_, err := w.Write([]byte(`{"status":"succeeded","run_id":"unrelated-execution"}`))
				if err != nil {
					t.Error(err)
				}
				return
			}
		}
		w.WriteHeader(reply.Code)
		if _, err := w.Write(reply.Body.Bytes()); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(h.Close)
	// Managed Hub servers do not accept caller-provided terminal verdicts.
	forged := httptest.NewRequest("POST", hub.APIPrefix+"/dispatches/update", bytes.NewBufferString(
		`{"project":"demo","request_id":"acceptance","run_id":"forged","status":"succeeded"}`))
	forged.Header.Set("Authorization", "Bearer "+agent.Token)
	refused := httptest.NewRecorder()
	handler.ServeHTTP(refused, forged)
	if refused.Code != http.StatusNotFound {
		t.Fatalf("managed Hub exposed the caller-provided verdict endpoint: HTTP %d", refused.Code)
	}

	t.Setenv("MANTIS_TOKEN", agent.Token)
	t.Setenv("MANTIS_LOOPFORGE_TOKEN", "")
	args := []string{"dispatch", "-url", h.URL, "-project", "demo", "-change", "bridge", "-request-id", "acceptance", "-loopforge-url", platform.URL, "-loopforge-project", "platform", "-workflow", "build"}
	if err := run(ctx, args); err != nil {
		t.Fatal(err)
	}
	peer, err := sqlite.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	held, err := peer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback() }()
	if err := run(ctx, args); err != nil {
		t.Fatalf("completed dispatch retry during a peer write: %v", err)
	}
	if submissions.Load() != 4 {
		t.Fatalf("wanted one reconciliation for each bad Hub response, got %d successful submissions", submissions.Load())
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
