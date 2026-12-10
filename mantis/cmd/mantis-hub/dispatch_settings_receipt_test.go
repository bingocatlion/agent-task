// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"

	"mantis.local/mantis/hub"
)

func TestRunnerSettingsCLI_ReplaysCommittedWritesAfterBadAcknowledgments(t *testing.T) {
	ctx := t.Context()
	database := filepath.Join(t.TempDir(), "hub.sqlite")
	writer, err := hub.Open(database, hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = writer.Close() })
	if err := writer.Init(ctx); err != nil {
		t.Fatal(err)
	}
	peer, err := hub.Open(database, hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	const token = "synthetic-owner-token-for-runner-settings"
	t.Setenv("MANTIS_OWNER_TOKEN", token)
	owner, err := peer.Authenticate(ctx, token, token)
	if err != nil {
		t.Fatal(err)
	}
	for _, project := range []string{"demo", "unused"} {
		if _, err := peer.CreateProject(ctx, owner, hub.Project{ID: project}); err != nil {
			t.Fatal(err)
		}
	}
	agent, err := peer.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "Runner fixture worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	writerHandler, err := hub.NewHandler(writer, token)
	if err != nil {
		t.Fatal(err)
	}
	peerHandler, err := hub.NewHandler(peer, token)
	if err != nil {
		t.Fatal(err)
	}
	type attempt struct{ requestID, input, result string }
	var mu sync.Mutex
	attempts := map[string][]attempt{}
	var pin hub.DispatchBinding
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var input struct {
			Project   string `json:"project"`
			RequestID string `json:"request_id"`
		}
		if err := json.Unmarshal(raw, &input); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
		rec := httptest.NewRecorder()
		key := r.URL.Path + ":" + input.Project
		mu.Lock()
		defer mu.Unlock()
		first := len(attempts[key]) == 0
		if first {
			writerHandler.ServeHTTP(rec, r)
		} else {
			peerHandler.ServeHTTP(rec, r)
		}
		attempts[key] = append(attempts[key], attempt{input.RequestID, string(raw), rec.Body.String()})
		w.Header().Set("Content-Type", "application/json")
		if !first || rec.Code != http.StatusOK {
			w.WriteHeader(rec.Code)
			_, _ = w.Write(rec.Body.Bytes())
			return
		}
		var response map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		switch key {
		case hub.APIPrefix + "/dispatches/bindings:demo":
			newer := hub.DispatchBinding{Project: "demo", BaseURL: "https://runner.example", PlatformProject: "tests",
				WorkflowID: "verify", RunnerID: "runner-b", Enabled: true}
			pin, err = peer.PutDispatchBinding(ctx, owner, newer)
			response["runner_id"] = newer.RunnerID
		case hub.APIPrefix + "/dispatches/auto-policy:demo":
			_, err = peer.PutAutoDispatchPolicy(ctx, owner, hub.AutoDispatchPolicy{Project: "demo"})
			response["agent_id"] = "some-other-agent"
		case hub.APIPrefix + "/dispatches/auto-policy:unused":
			delete(response, "enabled")
		default:
			t.Errorf("unexpected settings route: %s", key)
		}
		if err != nil {
			t.Error(err)
		}
		if err := json.NewEncoder(w).Encode(response); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)
	if err := run(ctx, []string{"dispatch-bind", "-url", server.URL, "-project", "demo", "-loopforge-url", "https://runner.example/",
		"-loopforge-project", "tests", "-workflow", "verify", "-runner", "runner-a"}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	newer := pin
	mu.Unlock()
	if newer.Version != 2 {
		t.Fatalf("peer did not advance the Runner binding: %+v", newer)
	}
	if err := run(ctx, []string{"dispatch-auto", "-url", server.URL, "-project", "demo", "-action", "enable", "-binding", newer.ID,
		"-agent", agent.ID, "-request-id", "original-policy"}); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, []string{"dispatch-auto", "-url", server.URL, "-project", "unused", "-action", "disable"}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, key := range []string{"/dispatches/bindings:demo", "/dispatches/auto-policy:demo", "/dispatches/auto-policy:unused"} {
		replies := attempts[hub.APIPrefix+key]
		if len(replies) != 2 || replies[0].requestID == "" || replies[0] != replies[1] {
			t.Errorf("%s did not recover the original keyed response: %d attempts", key, len(replies))
		}
	}
	policy, err := peer.AutoDispatchPolicy(ctx, owner, "demo")
	if err != nil || policy.Enabled || policy.BindingID != newer.ID || policy.BindingVersion != 2 || policy.AgentID != agent.ID {
		t.Fatalf("the old enable response changed the later disabled policy: %+v (%v)", policy, err)
	}
}
