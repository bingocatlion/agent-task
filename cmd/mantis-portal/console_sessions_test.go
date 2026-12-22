// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
)

func TestPortalConsoleBridgeDerivesAccountAndRechecksProject(t *testing.T) {
	bridge, writer := strings.Repeat("a", 32), strings.Repeat("b", 32)
	execution := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookie, err := r.Cookie(executionCookie)
		if err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/auth/current":
			if cookie.Value == "guest" {
				_, _ = fmt.Fprint(w, `{"authRequired":true,"user":{"id":0,"isGuest":true}}`)
				return
			}
			id, login := 7, "alice"
			if cookie.Value == "second" {
				id, login = 8, "bob"
			}
			_, _ = fmt.Fprintf(w, `{"authRequired":true,"user":{"id":%d,"loginName":%q,"isGuest":false}}`, id, login)
		case "/api/projects/execution-project":
			if cookie.Value == "no-project" {
				w.WriteHeader(http.StatusForbidden)
			}
		default:
			t.Error("unexpected Execution route")
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(execution.Close)
	calls := make(chan struct {
		Account int64
		Path    string
	}, 16)
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/hub/v1/whoami":
			_, _ = fmt.Fprint(w, `{"project":"demo","agent_id":"shared-project-writer","scope":"write"}`)
			return
		case "/api/hub/v1/projects/demo/tasks":
			if r.Header.Get(consoleBridgeHeader) != "" {
				t.Error("generic proxy forwarded a browser bridge header")
			}
			_, _ = fmt.Fprint(w, "[]")
			return
		}
		if r.Header.Get(consoleBridgeHeader) != bridge || r.Header.Get("Authorization") != "Bearer "+writer ||
			r.Header.Get("Cookie") != "" || r.Header.Get("Origin") != "" {
			t.Error("managed call did not preserve the two server-side authority boundaries")
		}
		var in struct {
			Account int64  `json:"execution_user_id"`
			Project string `json:"project"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Project != "demo" {
			t.Error("managed call did not preserve the authorized project")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		calls <- struct {
			Account int64
			Path    string
		}{in.Account, r.URL.Path}
		switch r.URL.Path {
		case consoleHubRoute:
			_, _ = fmt.Fprint(w, `{"session":{"id":"first","project":"demo","state":"active"},"token":"one-time-test-response"}`)
		case consoleHubRoute + "/list":
			_, _ = fmt.Fprint(w, `{"sessions":[{"id":"first","project":"demo","state":"active","token":"must-not-propagate"}]}`)
		case consoleHubRoute + "/revoke":
			w.WriteHeader(http.StatusNotFound)
		default:
			t.Error("unexpected Hub route")
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(hub.Close)
	root := t.TempDir()
	for name, content := range map[string]string{
		"token": writer,
		"members": `{"members":[
			{"execution_user_id":7,"execution_login":"alice","projects":[{"hub_project":"demo","execution_project":"execution-project","hub_token_file":"token"}]},
			{"execution_user_id":8,"execution_login":"bob","projects":[{"hub_project":"demo","execution_project":"execution-project","hub_token_file":"token"}]}
		]}`,
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	hubURL, err := upstreamAddress(hub.URL)
	if err != nil {
		t.Fatal(err)
	}
	executionURL, err := upstreamAddress(execution.URL)
	if err != nil {
		t.Fatal(err)
	}
	p, err := newPortal("/team", hubURL, executionURL, executionURL, "https://portal.example.test", fstest.MapFS{
		"index.html": {Data: []byte("portal")},
	})
	if err != nil {
		t.Fatal(err)
	}
	p.sessions = newTeamSessions(filepath.Join(root, "members"), hubURL, executionURL)
	p.consoleBridge = bridge
	request := func(method, path, cookie, origin, body string, status int) string {
		t.Helper()
		req := httptest.NewRequest(method, "https://portal.example.test/team"+path, strings.NewReader(body))
		req.AddCookie(&http.Cookie{Name: executionCookie, Value: cookie})
		req.Header.Set("Origin", origin)
		req.Header.Set(consoleBridgeHeader, "browser-value")
		req.Header.Set("Authorization", "Bearer browser-value")
		response := httptest.NewRecorder()
		p.ServeHTTP(response, req)
		if response.Code != status {
			t.Fatalf("%s %s returned %d, want %d", method, path, response.Code, status)
		}
		return response.Body.String()
	}
	const origin = "https://portal.example.test"
	const resource = consolePortalPrefix + "demo/sessions"
	request(http.MethodPost, resource, "guest", origin, `{"request_id":"test"}`, http.StatusUnauthorized)
	request(http.MethodPost, resource, "no-project", origin, `{"request_id":"test"}`, http.StatusForbidden)
	request(http.MethodPost, resource, "first", "https://other.example.test", `{"request_id":"test"}`, http.StatusForbidden)
	request(http.MethodPost, resource, "first", origin, `{"request_id":"test","execution_user_id":8}`, http.StatusBadRequest)
	request(http.MethodPost, resource, "first", origin, `{"request_id":"test","project":"another"}`, http.StatusBadRequest)
	if len(calls) != 0 {
		t.Fatal("operational authorization failure reached the Hub")
	}

	issued := request(http.MethodPost, resource, "first", origin, `{"request_id":"test"}`, http.StatusOK)
	if !strings.Contains(issued, "one-time-test-response") || strings.Contains(issued, bridge) || strings.Contains(issued, writer) {
		t.Fatal("Portal did not preserve one-time instance delivery")
	}
	list := request(http.MethodPost, resource+"/list", "second", origin, "{}", http.StatusOK)
	if strings.Contains(list, "must-not-propagate") {
		t.Fatal("a list relayed upstream credential fields")
	}
	request(http.MethodPost, resource+"/revoke", "second", origin, `{"instance_id":"first"}`, http.StatusNotFound)
	request(http.MethodGet, teamHubPrefix+"demo/api/hub/v1/projects/demo/tasks", "first", origin, "", http.StatusOK)
	for index, want := range []int64{7, 8, 8} {
		select {
		case call := <-calls:
			if call.Account != want {
				t.Fatalf("managed hop %d used a different active account", index)
			}
		default:
			t.Fatalf("missing managed hop %d", index)
		}
	}
}
