// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

func TestPortalProxy(t *testing.T) {
	mount := "/team/mantis"
	reportedExecutionSite := "https://execution.example.test"
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != "/hub-svc/api/hub/v1/projects?limit=2" ||
			r.Header.Get("Authorization") != "Bearer hub-test" || r.Header.Get("Cookie") != "" ||
			r.Header.Get("X-Forwarded-Prefix") != mount {
			t.Errorf("Hub upstream: %s; unexpected headers", r.URL.RequestURI())
		}
		w.Header().Set("Set-Cookie", "hub-private=unexpected; Path=/")
		_, _ = io.WriteString(w, "hub-projects")
	}))
	defer hub.Close()

	artifact := bytes.Repeat([]byte("mantis artifact\x00"), 1<<19)
	execution := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "portal.example.test" || r.Header.Get("X-Forwarded-Prefix") != mount ||
			r.Header.Get("X-Forwarded-Host") != "portal.example.test" || r.Header.Get("X-Forwarded-Proto") != "https" {

			t.Error("execution upstream did not receive canonical forwarded metadata")
		}
		switch r.URL.Path {
		case "/api/auth/password":
			if r.Header.Get("Staffname") != "" || r.Header.Get("X-AgentFlow-Gateway-Secret") != "" {
				t.Error("execution upstream received a browser identity header")
			}
			http.SetCookie(w, &http.Cookie{Name: "execution_session", Value: "test", Path: "/", HttpOnly: true})
			http.Redirect(w, r, "/api/auth/current?return=board", http.StatusSeeOther)
		case "/knowledge-oauth-done.html", "/knowledge-oauth-done.js", "/gongfeng-oauth-done.html", "/gongfeng-oauth-done.js":
			_, _ = io.WriteString(w, r.URL.Path)
		case "/api/runs/proof/stream":
			if r.Header.Get("Cookie") != "execution_session=test" {
				t.Error("execution upstream lost its session cookie")
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "event: ready\ndata: 42\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		case "/api/runs/proof/artifacts/archive":
			http.ServeContent(w, r, "archive.bin", time.Time{}, bytes.NewReader(artifact))
		default:
			t.Errorf("unexpected execution route %q", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer execution.Close()

	hubAddr, _ := upstreamAddress(hub.URL + "/hub-svc")
	execAddr, _ := upstreamAddress(execution.URL)
	site, _ := upstreamAddress(reportedExecutionSite)
	web := fstest.MapFS{
		"index.html":        {Data: []byte("<html>team workbench</html>")},
		"assets/runtime.js": {Data: []byte("export {};")},
		"assets/sdk.wasm":   {Data: []byte("\x00asm\x01\x00\x00\x00")},
	}
	portal, err := newPortal(mount, hubAddr, execAddr, site, "https://portal.example.test", web)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(portal)
	defer server.Close()

	send := func(method, path string, headers map[string]string, status int) *http.Response {
		t.Helper()
		client := server.Client()
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		req, err := http.NewRequest(method, server.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		for name, value := range headers {
			req.Header.Set(name, value)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != status {
			resp.Body.Close()
			t.Fatalf("%s %s returned %d, want %d", method, path, resp.StatusCode, status)
		}
		return resp
	}

	redirect := send("GET", mount+"?mode=team", nil, 307)
	if want := mount + "/?mode=team"; redirect.Header.Get("Location") != want {
		t.Errorf("mount redirect = %q, want %q", redirect.Header.Get("Location"), want)
	}
	redirect.Body.Close()
	index := send("GET", mount+"/", nil, 200)
	policy := index.Header.Get("Content-Security-Policy")
	if !strings.Contains(policy, "script-src 'self' 'wasm-unsafe-eval';") || strings.Contains(policy, "'unsafe-eval'") {
		t.Errorf("unexpected portal script policy %q", policy)
	}
	index.Body.Close()
	send("GET", mount+"/assets/runtime.js", nil, 200).Body.Close()
	wasm := send("GET", mount+"/assets/sdk.wasm", nil, 200)
	if contentType := wasm.Header.Get("Content-Type"); contentType != "application/wasm" {
		t.Errorf("execution SDK content type is %q", contentType)
	}
	wasm.Body.Close()
	send("GET", "/api/auth/password", nil, 404).Body.Close()
	config := send("GET", mount+"/api/mantis-portal", nil, 200)
	var metadata portalConfig
	err = json.NewDecoder(config.Body).Decode(&metadata)
	config.Body.Close()
	if err != nil || metadata.ExecutionSite != reportedExecutionSite ||
		metadata.Mount != mount || metadata.ProtocolVersion != 1 {
		t.Fatalf("unexpected portal configuration: %+v (%v)", metadata, err)
	}

	hubReply := send("GET", mount+"/api/hub/v1/projects?limit=2", map[string]string{
		"Authorization": "Bearer hub-test", "Cookie": "execution_session=test",
	}, 200)
	if hubReply.Header.Get("Set-Cookie") != "" {
		t.Error("Hub upstream set an execution browser cookie")
	}
	hubReply.Body.Close()

	send("POST", mount+"/api/auth/password", map[string]string{
		"Origin": "https://other.example.test", "Cookie": "execution_session=test",
	}, 403).Body.Close()
	login := send("POST", mount+"/api/auth/password", map[string]string{
		"Origin": "https://portal.example.test", "Staffname": "test", "X-AgentFlow-Gateway-Secret": "supplied-by-client",
	}, 303)
	cookies := login.Cookies()
	if len(cookies) != 1 || !cookies[0].HttpOnly || cookies[0].Path != mount+"/" ||
		login.Header.Get("Location") != mount+"/api/auth/current?return=board" {
		t.Fatalf("cookie or redirect scope was lost: %v, %s", cookies, login.Header.Get("Location"))
	}
	login.Body.Close()
	for _, name := range []string{"/knowledge-oauth-done.html", "/knowledge-oauth-done.js", "/gongfeng-oauth-done.html", "/gongfeng-oauth-done.js"} {
		reply := send("GET", mount+name, nil, 200)
		got, err := io.ReadAll(reply.Body)
		reply.Body.Close()
		if err != nil || string(got) != name {
			t.Errorf("completion asset %q: body=%q err=%v", name, got, err)
		}
		send("POST", mount+name, nil, 405).Body.Close()
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", server.URL+mount+"/api/runs/proof/stream", nil)
	req.Header.Set("Cookie", "execution_session=test")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if first, err := bufio.NewReader(resp.Body).ReadString('\n'); err != nil || first != "event: ready\n" {
		t.Errorf("portal did not flush first SSE event: %q, %v", first, err)
	}
	resp.Body.Close()

	download := send("GET", mount+"/api/runs/proof/artifacts/archive", nil, 200)
	digest := sha256.New()
	n, err := io.Copy(digest, download.Body)
	download.Body.Close()
	want := sha256.Sum256(artifact)
	if err != nil || n != int64(len(artifact)) || !bytes.Equal(digest.Sum(nil), want[:]) {
		t.Fatalf("artifact corrupted: bytes=%d err=%v", n, err)
	}
	partial := send("GET", mount+"/api/runs/proof/artifacts/archive", map[string]string{"Range": "bytes=0-31"}, 206)
	body, err := io.ReadAll(partial.Body)
	partial.Body.Close()
	if err != nil || !bytes.Equal(body, artifact[:32]) {
		t.Fatalf("range download corrupted: bytes=%d err=%v", len(body), err)
	}
	t.Logf("SSE flushed; %d-byte artifact and Range verified, sha256=%x", n, want)
}
