// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
)

func TestTeamHubRejectsBroaderCredential(t *testing.T) {
	execution := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cookie, err := r.Cookie(executionCookie); err != nil || cookie.Value != "session" {
			t.Error("execution did not receive the browser session")
		}
		switch r.URL.Path {
		case "/api/auth/current":
			_, _ = fmt.Fprint(w, `{"authRequired":true,"user":{"id":7,"loginName":"test-member","isGuest":false}}`)
		case "/api/projects/exec-proof":
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected execution path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer execution.Close()

	secret := strings.Repeat("a", 32)
	broader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/hub/v1/whoami" || r.Header.Get("Authorization") != "Bearer "+secret ||
			r.Header.Get("Cookie") != "" {
			t.Error("the unverified Hub credential was forwarded beyond whoami")
			http.NotFound(w, r)
			return
		}
		_, _ = fmt.Fprint(w, `{"agent_id":"owner","owner":true}`)
	}))
	defer broader.Close()

	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "token"), []byte(secret), 0o600); err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(root, "members.json")
	if err := os.WriteFile(config, []byte(`{"members":[{"execution_user_id":7,"execution_login":"test-member","projects":[{"hub_project":"hub-proof","execution_project":"exec-proof","hub_token_file":"token"}]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	hubURL, _ := upstreamAddress(broader.URL)
	executionURL, _ := upstreamAddress(execution.URL)
	portal, err := newPortal("/team", hubURL, executionURL, executionURL, "", fstest.MapFS{
		"index.html": {Data: []byte("portal")},
	})
	if err != nil {
		t.Fatal(err)
	}
	portal.sessions = newTeamSessions(config, hubURL, executionURL)
	req := httptest.NewRequest("GET", "/team"+teamHubPrefix+"hub-proof/api/hub/v1/projects/hub-proof/tasks", nil)
	req.AddCookie(&http.Cookie{Name: executionCookie, Value: "session"})
	req.Header.Set("Authorization", "Bearer browser-value")
	response := httptest.NewRecorder()
	portal.ServeHTTP(response, req)
	if response.Code != http.StatusForbidden {
		t.Fatalf("expected denial of an owner credential, got %d", response.Code)
	}
}

func TestTeamHubValidatesPublicHTTPSOriginBeforeForwarding(t *testing.T) {
	execution := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookie, err := r.Cookie(executionCookie)
		if err != nil || cookie.Value != "session" {
			http.Error(w, "missing execution session", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/auth/current":
			_, _ = fmt.Fprint(w, `{"authRequired":true,"user":{"id":7,"loginName":"test-member","isGuest":false}}`)
		case "/api/projects/exec-proof":
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer execution.Close()

	const public = "https://portal.example.test"
	const project = "hub-proof"
	secret := strings.Repeat("a", 32)
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/hub/v1/whoami":
			_, _ = fmt.Fprint(w, `{"project":"hub-proof","agent_id":"member","scope":"write"}`)
		case "/api/hub/v1/dispatches/submit":
			if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+secret ||
				r.Header.Get("Cookie") != "" || r.Header.Get("Origin") != "" {
				t.Error("scoped Hub write should carry only the verified server credential")
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.WriteHeader(http.StatusCreated)
		default:
			http.NotFound(w, r)
		}
	}))
	defer hub.Close()

	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "token"), []byte(secret), 0o600); err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(root, "members.json")
	if err := os.WriteFile(config, []byte(`{"members":[{"execution_user_id":7,"execution_login":"test-member","projects":[{"hub_project":"hub-proof","execution_project":"exec-proof","hub_token_file":"token"}]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	hubURL, _ := upstreamAddress(hub.URL)
	executionURL, _ := upstreamAddress(execution.URL)
	portal, err := newPortal("/team", hubURL, executionURL, executionURL, public, fstest.MapFS{
		"index.html": {Data: []byte("portal")},
	})
	if err != nil {
		t.Fatal(err)
	}
	portal.sessions = newTeamSessions(config, hubURL, executionURL)

	tests := []struct {
		name    string
		origins []string
		status  int
	}{
		{"public HTTPS origin", []string{public}, http.StatusCreated},
		{"cross-origin", []string{"https://other.example.test"}, http.StatusForbidden},
		{"missing origin", nil, http.StatusForbidden},
		{"ambiguous origin", []string{public, "https://other.example.test"}, http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest("POST", "/team"+teamHubPrefix+project+"/api/hub/v1/dispatches/submit", strings.NewReader("{}"))
			req.AddCookie(&http.Cookie{Name: executionCookie, Value: "session"})
			req.Header["Origin"] = tt.origins
			response := httptest.NewRecorder()
			portal.ServeHTTP(response, req)
			if response.Code != tt.status {
				t.Fatalf("status %d, want %d: %s", response.Code, tt.status, response.Body.String())
			}
		})
	}
}

func TestTeamHubTaskLinkPeerRequiresLiveMatchingGrant(t *testing.T) {
	const primary = "hub-primary"
	const peer = "hub-peer"
	primaryToken := strings.Repeat("a", 32)
	peerToken := strings.Repeat("b", 32)
	var observations sync.Mutex
	var calls []string
	var peerHeader string
	recordHop := func(hop string) {
		observations.Lock()
		defer observations.Unlock()
		calls = append(calls, hop)
	}
	execution := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookie, err := r.Cookie(executionCookie)
		if err != nil {
			t.Error("missing execution session")
			http.NotFound(w, r)
			return
		}
		switch r.URL.Path {
		case "/api/auth/current":
			_, _ = fmt.Fprint(w, `{"authRequired":true,"user":{"id":7,"loginName":"member","isGuest":false}}`)
		case "/api/projects/exec-primary":
			w.WriteHeader(http.StatusOK)
		case "/api/projects/exec-peer":
			recordHop("execution-peer")
			if cookie.Value == "peer-revoked" {
				w.WriteHeader(http.StatusForbidden)
			} else {
				w.WriteHeader(http.StatusOK)
			}
		default:
			t.Errorf("unexpected Execution route %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer execution.Close()
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has(taskLinkPeerSelector) {
			t.Error("Portal peer selector reached the Hub")
		}
		if r.URL.Path == "/api/hub/v1/whoami" {
			switch r.Header.Get("Authorization") {
			case "Bearer " + primaryToken:
				_, _ = fmt.Fprint(w, `{"project":"hub-primary","agent_id":"actor","scope":"read"}`)
			case "Bearer " + peerToken:
				recordHop("hub-peer")
				_, _ = fmt.Fprint(w, `{"project":"hub-peer","agent_id":"actor","scope":"read"}`)
			default:
				t.Error("unexpected credential")
				http.NotFound(w, r)
			}
			return
		}
		observations.Lock()
		peerHeader = r.Header.Get(taskLinkPeerHeader)
		observations.Unlock()
		if r.Header.Get("Authorization") != "Bearer "+primaryToken {
			t.Error("expected verified primary credential")
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer hub.Close()

	root := t.TempDir()
	for name, contents := range map[string]string{
		"primary": primaryToken,
		"peer":    peerToken,
		"members": `{"members":[{"execution_user_id":7,"execution_login":"member","projects":[{"hub_project":"hub-primary","execution_project":"exec-primary","hub_token_file":"primary"},{"hub_project":"hub-peer","execution_project":"exec-peer","hub_token_file":"peer"}]}]}`,
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	hubURL, _ := upstreamAddress(hub.URL)
	executionURL, _ := upstreamAddress(execution.URL)
	portal, err := newPortal("/team", hubURL, executionURL, executionURL, "", fstest.MapFS{
		"index.html": {Data: []byte("portal")},
	})
	if err != nil {
		t.Fatal(err)
	}
	portal.sessions = newTeamSessions(filepath.Join(root, "members"), hubURL, executionURL)
	const linkPath = "/api/hub/v1/projects/" + primary + "/tasks/task/links/link"
	const activityPath = "/api/hub/v1/projects/task-link-activity"
	for _, trial := range []struct {
		name, method, path, query, cookie, wantHop string
		attachPeer                                 bool
	}{
		{"exact link", http.MethodGet, linkPath, "?peer_project=" + peer, "live", "execution-peer,hub-peer", true},
		{"activity", http.MethodPost, activityPath, "?peer_project=" + peer, "live", "execution-peer,hub-peer", true},
		{"revoked Execution peer", http.MethodGet, linkPath, "?peer_project=" + peer, "peer-revoked", "execution-peer", false},
		{"ungranted peer", http.MethodGet, linkPath, "?peer_project=ungranted", "live", "", false},
		{"ambiguous selector", http.MethodGet, linkPath, "?peer_project=" + peer + "&peer_project=other", "live", "", false},
		{"ordinary task route", http.MethodGet, "/api/hub/v1/projects/" + primary + "/tasks/task", "?peer_project=" + peer, "live", "", false},
		{"write", http.MethodPost, "/api/hub/v1/tasks/links/create", "?peer_project=" + peer, "live", "", false},
		{"no selector", http.MethodGet, linkPath, "", "live", "", false},
	} {
		t.Run(trial.name, func(t *testing.T) {
			observations.Lock()
			calls = nil
			peerHeader = ""
			observations.Unlock()
			req := httptest.NewRequest(trial.method, "/team"+teamHubPrefix+primary+trial.path+trial.query, nil)
			req.Header.Set("Origin", "http://example.com")
			req.Header.Set(taskLinkPeerHeader, "Bearer forged")
			req.AddCookie(&http.Cookie{Name: executionCookie, Value: trial.cookie})
			response := httptest.NewRecorder()
			portal.ServeHTTP(response, req)
			observations.Lock()
			defer observations.Unlock()
			if response.Code != http.StatusNotFound || strings.Join(calls, ",") != trial.wantHop {
				t.Fatalf("unexpected status %d or authorization hops %v", response.Code, calls)
			}
			expected := ""
			if trial.attachPeer {
				expected = "Bearer " + peerToken
			}
			if peerHeader != expected {
				t.Error("incorrect peer credential reached the Hub")
			}
		})
	}
}
