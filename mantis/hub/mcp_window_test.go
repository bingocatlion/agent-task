// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestMCPWindowCapabilityVersions(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value any
		want  bool
	}{
		{"current object", MCPWindowCapability(), true},
		{"legacy supported", true, true},
		{"legacy unsupported", false, false},
		{"missing", nil, false},
		{"unknown version", map[string]any{"version": "2"}, false},
		{"no version", map[string]any{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := SupportsMCPWindows(tc.value); got != tc.want {
				t.Fatalf("SupportsMCPWindows = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestMCPWindowTaskTransactionRechecksRootAndWindow(t *testing.T) {
	for _, side := range []string{"root", "window"} {
		t.Run(side, func(t *testing.T) {
			ctx := storage.WithCredentialRequestChannel(t.Context(), accessMCP)
			store, err := Open(filepath.Join(t.TempDir(), "hub.db"), Options{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			must(store.Init(ctx))
			ownerToken := rand.Text() + rand.Text()
			owner, err := store.Authenticate(ctx, ownerToken, ownerToken)
			must(err)
			_, err = store.CreateProject(ctx, owner, Project{ID: "demo"})
			must(err)
			registration := InstanceRegistration{OwnerUserID: "member", SessionID: "session", Source: "console"}
			root, err := store.RegisterInstance(ctx, owner, AgentInput{Project: "demo", Name: "root", Scope: "write"}, registration)
			must(err)
			window, err := store.RegisterInstance(ctx, owner, AgentInput{Project: "demo", Name: "window", Scope: "write"}, registration)
			must(err)
			rootActor, err := store.Authenticate(ctx, root.Token, ownerToken)
			must(err)
			actor, err := store.resolveMCPWindow(ctx, rootActor, window.Token)
			must(err)
			in := CreateTaskInput{Project: "demo", RequestID: "window-command", TaskDraft: TaskDraft{Title: "One task"}}
			created, err := store.CreateTask(ctx, actor, in)
			must(err)
			revoked := root.ID
			if side == "window" {
				revoked = window.ID
			}
			must(store.RevokeAgent(ctx, owner, revoked))
			assertDenied := func(err error) {
				t.Helper()
				if err == nil {
					t.Fatal("the transaction accepted stale window authority")
				}
				if code := PublicFault(err).Code; code != "FORBIDDEN" && code != "UNAUTHORIZED" {
					t.Fatalf("unexpected authority fault %q", code)
				}
			}
			_, err = store.CreateTask(ctx, actor, in)
			assertDenied(err)
			in.RequestID = "new-window-command"
			_, err = store.CreateTask(ctx, actor, in)
			assertDenied(err)
			_, err = store.GetTask(ctx, actor, "demo", created.ID)
			assertDenied(err)
			_, err = store.GetTask(ctx, owner, "demo", created.ID)
			must(err)
		})
	}
}

func TestMCPWindowIngressRejectsMarkedControlsWithoutHeader(t *testing.T) {
	for _, test := range []struct {
		name, body string
		deny       bool
	}{
		{"legacy ping", `{"jsonrpc":"2.0","id":1,"method":"ping"}`, false},
		{"legacy unmarked control", `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}`, false},
		{"legacy ordinary metadata value", `{"jsonrpc":"2.0","id":1,"method":"ping","params":{"_meta":{"label":"io.mantis.hub/window"}}}`, false},
		{"marked read reaches method middleware", `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta":{"io.mantis.hub/window":true}}}`, false},
		{"marked ping", `{"jsonrpc":"2.0","id":1,"method":"ping","params":{"_meta":{"io.mantis.hub/window":false}}}`, true},
		{"marked cancellation", `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1,"_meta":{"io.mantis.hub/window":true}}}`, true},
		{"marked request without ID", `{"jsonrpc":"2.0","method":"tools/list","params":{"_meta":{"io.mantis.hub/window":true}}}`, true},
		{"escaped marker", `{"jsonrpc":"2.0","id":1,"method":"ping","params":{"\u005fmeta":{"io.mantis.hub\u002fwindow":true}}}`, true},
		{"batch with a scoped call", `[{"jsonrpc":"2.0","id":1,"method":"ping"},{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{"_meta":{"io.mantis.hub/window":true}}}]`, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(test.body))
			response := httptest.NewRecorder()
			if allowed := boundMCPBody(response, req); allowed == test.deny {
				t.Fatalf("unexpected ingress decision %t for %s", allowed, test.name)
			}
			if test.deny && response.Code != http.StatusForbidden {
				t.Fatalf("denied request returned HTTP %d", response.Code)
			}
		})
	}
}
