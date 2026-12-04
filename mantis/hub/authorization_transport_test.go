// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

type requestBodyBarrier struct {
	body    *strings.Reader
	reading chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *requestBodyBarrier) Read(p []byte) (int, error) {
	b.once.Do(func() { close(b.reading) })
	<-b.release
	return b.body.Read(p)
}

// inFlightRequest pauses only after HTTP authentication has accepted the
// credential. The resumed dispatch must consult current project authority.
func inFlightRequest(t *testing.T, handler http.Handler, path, token, message string, changeAuthority func()) *httptest.ResponseRecorder {
	t.Helper()
	barrier := &requestBodyBarrier{body: strings.NewReader(message), reading: make(chan struct{}), release: make(chan struct{})}
	released := false
	defer func() {
		if !released {
			close(barrier.release)
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, path, io.NopCloser(barrier))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("Content-Type", "application/json")
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		done <- w
	}()
	select {
	case <-barrier.reading:
	case w := <-done:
		t.Fatalf("request ended before the authenticated body was read, HTTP %d", w.Code)
	case <-ctx.Done():
		t.Fatal("request did not reach the authenticated body")
	}
	changeAuthority()
	close(barrier.release)
	released = true
	select {
	case w := <-done:
		return w
	case <-ctx.Done():
		t.Fatal("the in-flight request did not finish")
		return nil
	}
}

func TestSQLiteInFlightAuthorizationRestMutationAndMCPRead(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "authorization-transport.sqlite")
	open := func() *Store {
		t.Helper()
		store, err := Open(path, Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		if err := store.Init(ctx); err != nil {
			t.Fatal(err)
		}
		return store
	}
	source, peer := open(), open()
	ownerToken := randomID("owner_")
	owner, err := source.Authenticate(ctx, ownerToken, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	handler, err := NewHandler(source, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	for _, command := range []struct {
		name, path, payload string
		status              int
	}{
		{"REST mutation", APIPrefix + "/tasks/create", `{"project":"demo","request_id":"after-revoke","title":"Would change tasks"}`, 401},
		{"MCP read", hubMCPPath, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"list_tasks","arguments":{"project":"demo"}}}`, 200},
	} {
		t.Run(command.name, func(t *testing.T) {
			worker, err := source.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "worker", Scope: "write"})
			if err != nil {
				t.Fatal(err)
			}
			response := inFlightRequest(t, handler, command.path, worker.Token, command.payload, func() {
				if err := peer.RevokeAgent(ctx, owner, worker.ID); err != nil {
					t.Fatal(err)
				}
			})
			if response.Code != command.status || !strings.Contains(response.Body.String(), "UNAUTHORIZED") {
				t.Fatalf("revoked request returned HTTP %d without the authorization fault", response.Code)
			}
		})
	}
	tasks, err := source.ListTasks(ctx, owner, "demo")
	if err != nil || len(tasks) != 0 {
		t.Fatalf("rejected requests changed the task list: count %d, error %v", len(tasks), err)
	}
	events, err := source.Events(ctx, owner, "demo", 0)
	if err != nil || len(events.Items) != 2 {
		t.Fatalf("rejected requests emitted an unexpected event: count %d, error %v", len(events.Items), err)
	}
	for _, event := range events.Items {
		if event.Kind != "agent_revoked" {
			t.Fatalf("unexpected event after rejected requests: %s", event.Kind)
		}
	}
	t.Run("scoped edit cannot commit after its exact credential is revoked", func(t *testing.T) {
		worker, err := source.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "scoped writer", Scope: "write"})
		if err != nil {
			t.Fatal(err)
		}
		task, err := source.CreateTask(ctx, owner, CreateTaskInput{Project: "demo", RequestID: "scoped-revoke-task",
			TaskDraft: TaskDraft{Title: "Original title"}})
		if err != nil {
			t.Fatal(err)
		}
		issued, err := source.IssueCredential(ctx, owner, worker.ID, IssueCredentialInput{Label: "Exact task",
			Permissions: []storage.CredentialPermission{{Resource: "task", ResourceID: task.ID, Action: "update", Channel: "rest"}}})
		if err != nil {
			t.Fatal(err)
		}
		payload := fmt.Sprintf(`{"project":"demo","task_id":%q,"expected_version":%d,"title":"Must not commit","request_id":"scoped-after-revoke"}`, task.ID, task.Version)
		response := inFlightRequest(t, handler, APIPrefix+"/tasks/update", issued.Token, payload, func() {
			if err := peer.RevokeCredential(ctx, owner, worker.ID, issued.TokenID); err != nil {
				t.Fatal(err)
			}
		})
		if response.Code != 401 || !strings.Contains(response.Body.String(), "UNAUTHORIZED") {
			t.Fatalf("scoped edit after revocation returned HTTP %d", response.Code)
		}
		current, err := peer.GetTask(ctx, owner, "demo", task.ID)
		if err != nil || current.Title != task.Title || current.Version != task.Version {
			t.Fatalf("rejected edit changed task %s: %v", task.ID, err)
		}
	})
}
