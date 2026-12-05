// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mantis.local/mantis/hub"
)

func TestManagedControl_HoldsExpiredTask_UntilOwnerConfirmsRunnerStopped(t *testing.T) {
	testManagedExpiredCancellation(t, false, "")
}

func TestRunnerOutbox_RecoversCancellation_WhenHubRestartsAfterLeaseExpiry(t *testing.T) {
	testManagedExpiredCancellation(t, true, "")
}

func TestRunnerOutbox_RecoversOriginalCancellationReceiptAfterSettlement(t *testing.T) {
	testManagedExpiredCancellation(t, true, "cancel-expired-run")
}

func testManagedExpiredCancellation(t *testing.T, background bool, cancelRequestID string) {
	t.Helper()
	// given
	ctx := t.Context()
	var timestamp atomic.Int64
	timestamp.Store(time.Now().UnixMilli())
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	options := hub.Options{Now: func() time.Time { return time.UnixMilli(timestamp.Load()) }}
	store, err := hub.Open(path, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const ownerToken = "owner-test-token-for-dispatch-control"
	owner, err := store.Authenticate(ctx, ownerToken, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	items, err := store.Import(ctx, owner, hub.ImportInput{Project: "demo", Change: "bridge", Entries: []hub.ImportEntry{
		{Key: "one", Title: "Run a task that can be cancelled", Fingerprint: strings.Repeat("a", 64)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "agent"})
	if err != nil {
		t.Fatal(err)
	}
	actor, err := store.Authenticate(ctx, agent.Token, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	var cancelled, settled atomic.Bool
	var cancels, lookups atomic.Int32
	var key string
	platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]any
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/runs/run-original/cancel":
			cancels.Add(1)
			cancelled.Store(true)
			payload = map[string]any{"ok": true}
		case r.Method == http.MethodPost && r.URL.Path == "/api/runs/dispatch/"+key+"/seal",
			r.Method == http.MethodGet && r.URL.Path == "/api/runs/by-dispatch-key/"+key:
			lookups.Add(1)
			status := "running"
			if cancelled.Load() {
				status = "cancelled"
			}
			payload = map[string]any{"id": "run-original", "workflowId": "build", "status": status, "dispatchSettled": settled.Load(),
				"executionContext": map[string]string{"projectId": "platform", "executionRunnerId": "fixture-runner"}}
		default:
			http.NotFound(w, r)
			return
		}
		if err := json.NewEncoder(w).Encode(payload); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(platform.Close)
	if _, err := store.PutDispatchBinding(ctx, owner, hub.DispatchBinding{Project: "demo", BaseURL: platform.URL,
		PlatformProject: "platform", WorkflowID: "build", RunnerID: "fixture-runner", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	in := hub.DispatchInput{ClaimInput: hub.ClaimInput{Project: "demo"}, RequestID: "cancel-fixture", BaseURL: platform.URL,
		WorkflowID: "build", PlatformProject: "platform"}
	dispatch, err := store.ReserveKeyedDispatch(ctx, actor, in)
	if err != nil || dispatch == nil {
		t.Fatalf("reserve: %+v, %v", dispatch, err)
	}
	key = dispatch.Key
	if _, err := store.UpdateDispatch(ctx, actor, hub.DispatchUpdate{Project: "demo", RequestID: in.RequestID, RunID: "run-original", Status: "running"}); err != nil {
		t.Fatal(err)
	}
	timestamp.Add(time.Hour.Milliseconds())
	endpoint, err := newClient(platform.URL, "platform-fixture-token")
	if err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewManagedHandler(store, ownerToken, managedDispatchStep(store, endpoint), managedDispatchControl(store, endpoint))
	if err != nil {
		t.Fatal(err)
	}
	request := func(token, action string, want int, controlID ...string) hub.Dispatch {
		t.Helper()
		input := map[string]string{"project": "demo", "request_id": "cancel-fixture", "action": action}
		if len(controlID) != 0 {
			input["control_request_id"] = controlID[0]
		}
		body, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, hub.APIPrefix+"/dispatches/reconcile", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s: HTTP %d, want %d, body %s", action, rec.Code, want, rec.Body.String())
		}
		var result hub.Dispatch
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	assertTask := func(status string) hub.TaskDetail {
		t.Helper()
		task, err := store.GetTask(ctx, owner, "demo", items[0].ID)
		if err != nil || task.Status != status || task.Attempt != dispatch.Attempt {
			t.Fatalf("expected original attempt in %s: %+v, %v", status, task, err)
		}
		return task
	}

	// when
	request(agent.Token, "cancel", http.StatusForbidden)
	if cancels.Load() != 0 {
		t.Fatal("unprivileged request reached the Runner")
	}
	var requested hub.Dispatch
	var resumed *hub.Store
	var firstCancellation hub.Dispatch
	inspect := hub.DispatchControlInput{Project: in.Project, RequestID: in.RequestID, Action: "inspect"}
	if background {
		if cancelRequestID != "" {
			firstCancellation = request(ownerToken, "cancel", http.StatusOK, cancelRequestID)
			if !firstCancellation.CancelRequested || firstCancellation.Status != "running" || lookups.Load() != 0 || cancels.Load() != 0 {
				t.Fatalf("expected an accepted intent before any platform calls: %+v", firstCancellation)
			}
		} else {
			cancel := inspect
			cancel.Action = "cancel"
			if _, err := store.BeginDispatchControl(ctx, owner, cancel); err != nil {
				t.Fatal(err)
			}
		}
		resumed, err = hub.Open(path, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := resumed.Close(); err != nil {
				t.Error(err)
			}
		})
		automaticDispatchCycle(ctx, resumed, endpoint)
		requested, err = resumed.BeginDispatchControl(ctx, owner, inspect)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		requested = request(ownerToken, "cancel", http.StatusOK)
	}
	assertTask("doing")
	if requested.Status != "running" || !requested.CancelRequested || requested.ReleasePending || cancels.Load() != 1 {
		t.Fatalf("an accepted cancellation must keep the task occupied: %+v", requested)
	}
	request(ownerToken, "retry", http.StatusConflict)
	reaped, err := store.Reap(ctx)
	if err != nil || reaped != 0 {
		t.Fatalf("unsettled Runner could be reaped: %d (%v)", reaped, err)
	}
	settled.Store(true)
	var observed hub.Dispatch
	if background {
		automaticDispatchCycle(ctx, resumed, endpoint)
		observed, err = resumed.BeginDispatchControl(ctx, owner, inspect)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		observed = request(ownerToken, "inspect", http.StatusOK)
	}
	if observed.Status != "cancelled" || observed.RunID != "run-original" || !observed.ReleasePending || len(assertTask("doing").Notes) != 1 {
		t.Fatalf("terminal stale evidence changed or was not recorded on the original task: %+v", observed)
	}
	for range 2 {
		if released := request(ownerToken, "release", http.StatusOK); released.ReleasePending || released.Status != "cancelled" {
			t.Fatalf("release changed the terminal outcome or kept occupancy: %+v", released)
		}
	}

	// then
	if task := assertTask("blocked"); len(task.Notes) != 1 || cancels.Load() != 1 {
		t.Fatalf("the Owner release duplicated platform cancellation or evidence: %+v", task)
	}
	firstRetry := request(ownerToken, "retry", http.StatusOK, "retry-after-confirmed-stop")
	request(ownerToken, "retry", http.StatusOK)
	assertTask("todo")
	claim, err := store.ClaimNext(ctx, actor, hub.ClaimInput{Project: "demo"})
	if err != nil || claim == nil || claim.ID != dispatch.TaskID || claim.Attempt != dispatch.Attempt+1 {
		t.Fatalf("expected a new attempt after confirmed stop: %+v (%v)", claim, err)
	}
	request(ownerToken, "retry", http.StatusConflict)
	peer, err := hub.Open(path, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := peer.Close(); err != nil {
			t.Error(err)
		}
	})
	handler, err = hub.NewManagedHandler(peer, ownerToken, managedDispatchStep(peer, endpoint), managedDispatchControl(peer, endpoint))
	if err != nil {
		t.Fatal(err)
	}
	beforeReplay := lookups.Load()
	if cancelRequestID != "" {
		replayedCancellation := request(ownerToken, "cancel", http.StatusOK, cancelRequestID)
		firstBody, firstErr := json.Marshal(firstCancellation)
		replayedBody, replayErr := json.Marshal(replayedCancellation)
		if firstErr != nil || replayErr != nil || !bytes.Equal(firstBody, replayedBody) ||
			lookups.Load() != beforeReplay || cancels.Load() != 1 {
			t.Fatal("the peer did not replay the original cancellation intent without contacting the Runner")
		}
		request(ownerToken, "release", http.StatusConflict, cancelRequestID)
		request(agent.Token, "cancel", http.StatusForbidden, cancelRequestID)
	}
	replayed := request(ownerToken, "retry", http.StatusOK, "retry-after-confirmed-stop")
	firstBody, err := json.Marshal(firstRetry)
	if err != nil {
		t.Fatal(err)
	}
	replayedBody, err := json.Marshal(replayed)
	if err != nil || !bytes.Equal(firstBody, replayedBody) || lookups.Load() != beforeReplay {
		t.Fatal("the peer did not recover the original retry without contacting the platform")
	}
	request(ownerToken, "release", http.StatusConflict, "retry-after-confirmed-stop")
	request(agent.Token, "retry", http.StatusForbidden, "retry-after-confirmed-stop")
	if _, err := store.ApplyVerifiedDispatchResult(ctx, actor, hub.DispatchUpdate{Project: "demo", RequestID: in.RequestID, RunID: "run-original", Status: "succeeded"}); err != nil {
		t.Fatalf("a stale verified callback should return its closed receipt: %v", err)
	}
	current, err := store.GetTask(ctx, owner, "demo", dispatch.TaskID)
	if err != nil || current.Attempt != claim.Attempt || current.Status != "doing" || len(current.Notes) != 1 {
		t.Fatalf("the old dispatch altered a new claim: %+v (%v)", current, err)
	}
}
