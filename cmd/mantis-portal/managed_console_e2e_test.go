// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/fstest"
	"time"
)

func TestManagedConsolePortalToSQLiteHub(t *testing.T) {
	binary := os.Getenv("MANTIS_MANAGED_E2E_HUB_BIN")
	if binary == "" {
		t.Skip("set MANTIS_MANAGED_E2E_HUB_BIN to the absolute path of a prebuilt managed-console mantis-hub")
	}
	if info, err := os.Stat(binary); !filepath.IsAbs(binary) || err != nil || !info.Mode().IsRegular() {
		t.Fatal("configured mantis-hub binary is unavailable")
	}
	dir := t.TempDir()
	owner, bridge := rand.Text()+rand.Text(), rand.Text()+rand.Text()
	privateFile := func(name string, contents []byte) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, contents, 0600); err != nil {
			t.Fatal("could not write a private fixture file")
		}
		return path
	}
	db, bridgeFile := privateFile("console.sqlite", nil), privateFile("bridge.key", []byte(bridge))
	var contentKey [32]byte
	if _, err := rand.Read(contentKey[:]); err != nil {
		t.Fatal("could not generate a private fixture content key")
	}
	keyring, err := json.Marshal(struct {
		Active string            `json:"active"`
		Keys   map[string]string `json:"keys"`
	}{Active: "fixture", Keys: map[string]string{"fixture": base64.StdEncoding.EncodeToString(contentKey[:])}})
	if err != nil {
		t.Fatal("could not encode the fixture content keyring")
	}
	clear(contentKey[:])
	keyFile := privateFile("content-keys.json", keyring)
	clear(keyring)
	hubURL := startManagedConsoleTestHub(t, binary, dir, db, owner, bridgeFile, keyFile)

	transport := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(address)
		if ip := net.ParseIP(host); err != nil || ip == nil || !ip.IsLoopback() {
			return nil, errors.New("the fixture only permits loopback traffic")
		}
		return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, network, address)
	}}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	type identity struct {
		ID      string `json:"agent_id"`
		Project string `json:"project"`
		Scope   string `json:"scope"`
		Owner   bool   `json:"owner"`
	}
	call := func(stage, base, method, path, bearer, cookie string, body, out any, want int) {
		t.Helper()
		var input io.Reader
		if body != nil {
			encoded, err := json.Marshal(body)
			if err != nil {
				t.Fatalf("%s: could not encode request", stage)
			}
			input = bytes.NewReader(encoded)
		}
		req, err := http.NewRequestWithContext(t.Context(), method, base+path, input)
		if err != nil {
			t.Fatalf("%s: could not build request", stage)
		}
		if input != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		if cookie != "" {
			req.AddCookie(&http.Cookie{Name: executionCookie, Value: cookie})
			if method == http.MethodPost {
				req.Header.Set("Origin", req.URL.Scheme+"://"+req.URL.Host)
			}
		}
		reply, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s: HTTP request failed", stage)
		}
		defer reply.Body.Close()
		if reply.StatusCode != want {
			t.Fatalf("%s: HTTP status %d, want %d", stage, reply.StatusCode, want)
		}
		if strings.HasPrefix(path, consolePortalPrefix) && reply.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("%s: private response is cacheable", stage)
		}
		if out != nil {
			const maxReply = 1 << 20
			payload, err := io.ReadAll(io.LimitReader(reply.Body, maxReply+1))
			if err != nil || len(payload) > maxReply || json.Unmarshal(payload, out) != nil {
				t.Fatalf("%s: could not decode the response", stage)
			}
			if (strings.HasSuffix(path, "/list") || strings.HasSuffix(path, "/revoke")) && bytes.Contains(payload, []byte(`"token"`)) {
				t.Fatalf("%s: a metadata response included a token field", stage)
			}
		}
	}

	const api = "/api/hub/v1"
	const project, executionProject = "managed-e2e", "execution-e2e"
	hubBase := hubURL.String()
	var storageIdentity struct {
		Engine  string `json:"engine"`
		Version int    `json:"schema_version"`
	}
	call("verify SQLite storage", hubBase, http.MethodGet, api+"/storage/identity", owner, "", nil, &storageIdentity, http.StatusOK)
	if storageIdentity.Engine != "sqlite" || storageIdentity.Version < 66 {
		t.Fatal("the Hub did not report the required SQLite migration")
	}
	call("create project", hubBase, http.MethodPost, api+"/projects", owner, "", map[string]string{"id": project}, nil, http.StatusOK)
	var writer struct {
		identity
		Token string `json:"token"`
	}
	call("create scoped sponsor", hubBase, http.MethodPost, api+"/agents", owner, "",
		map[string]string{"project": project, "scope": "write", "name": "Shared test sponsor", "request_id": "managed-e2e-sponsor"},
		&writer, http.StatusOK)
	if writer.Token == "" || writer.Project != project || writer.Scope != "write" || writer.Owner {
		t.Fatal("the real Hub did not issue a project writer")
	}
	privateFile("writer.key", []byte(writer.Token))
	grant := []projectGrant{{HubProject: project, ExecutionProject: executionProject, TokenFile: "writer.key"}}
	members, err := json.Marshal(memberConfig{Members: []teamMember{
		{UserID: 701, Login: "managed-alice", Projects: grant},
		{UserID: 702, Login: "managed-bob", Projects: grant},
	}})
	if err != nil {
		t.Fatal("could not encode fixture membership")
	}
	membersFile := privateFile("members.json", members)

	aliceCookie, bobCookie := rand.Text(), rand.Text()
	var denyBob atomic.Bool
	execution := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var user executionIdentity
		if cookie, err := r.Cookie(executionCookie); err == nil {
			switch cookie.Value {
			case aliceCookie:
				user = executionIdentity{ID: 701, Login: "managed-alice"}
			case bobCookie:
				user = executionIdentity{ID: 702, Login: "managed-bob"}
			}
		}
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path == "/api/auth/current" {
			user.Guest = user.ID == 0
			portalJSON(w, http.StatusOK, executionSession{User: user, AuthRequired: true})
			return
		}
		if user.ID == 0 || (user.ID == 702 && denyBob.Load()) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch r.URL.Path {
		case "/api/projects":
			portalJSON(w, http.StatusOK, []portalProject{{ID: executionProject}})
		case "/api/projects/" + executionProject:
			portalJSON(w, http.StatusOK, portalProject{ID: executionProject})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(execution.Close)
	executionURL, err := upstreamAddress(execution.URL)
	if err != nil {
		t.Fatal("invalid Execution fixture address")
	}
	p, err := newPortal("/console-e2e", hubURL, executionURL, executionURL, "", fstest.MapFS{
		"index.html": {Data: []byte("console end-to-end fixture")},
	})
	if err != nil {
		t.Fatal("could not construct the real Portal")
	}
	p.sessions = newTeamSessions(membersFile, hubURL, executionURL)
	p.sessions.client.Transport = transport
	p.hub.Transport = transport
	p.consoleBridge, err = readPortalConsoleBridge(bridgeFile)
	if err != nil {
		t.Fatal("real Portal could not load its fixture bridge")
	}
	p.config.TeamSession, p.config.ConsoleSessions = true, true
	portal := httptest.NewServer(p)
	t.Cleanup(portal.Close)
	portalBase := portal.URL + p.config.Mount
	for _, member := range []struct{ login, cookie string }{{"managed-alice", aliceCookie}, {"managed-bob", bobCookie}} {
		var who portalSession
		call("verify authenticated Portal project", portalBase, http.MethodGet, "/api/mantis-portal/session", "", member.cookie, nil, &who, http.StatusOK)
		if !who.Authenticated || who.Login != member.login || len(who.Projects) != 1 || who.Projects[0].ID != project {
			t.Fatal("an active Execution identity could not load the actual Hub project through Portal")
		}
	}

	resource := consolePortalPrefix + project + "/sessions"
	body := map[string]string{"request_id": "same-issuance-id-for-two-accounts"}
	var alice, bob, replay portalConsoleIssue
	call("unauthenticated issuance", portalBase, http.MethodPost, resource, "", "", body, nil, http.StatusUnauthorized)
	call("issue Alice's instance", portalBase, http.MethodPost, resource, "", aliceCookie, body, &alice, http.StatusOK)
	call("issue Bob's instance", portalBase, http.MethodPost, resource, "", bobCookie, body, &bob, http.StatusOK)
	call("recover Alice's issue metadata", portalBase, http.MethodPost, resource, "", aliceCookie, body, &replay, http.StatusOK)
	if alice.Token == "" || bob.Token == "" || alice.Token == bob.Token || alice.Session.ID == "" || bob.Session.ID == "" ||
		alice.Session.ID == bob.Session.ID || replay.Session.ID != alice.Session.ID || replay.Token != "" {
		t.Fatal("issuance did not preserve one-time credentials and separate accounts")
	}
	for _, issued := range []portalConsoleIssue{alice, bob} {
		lifetime := issued.Session.ExpiresAt.Sub(issued.Session.StartedAt)
		if issued.Session.Project != project || lifetime <= 0 || lifetime > 8*time.Hour {
			t.Fatal("issued instance exceeded its project or lifetime scope")
		}
	}
	for _, item := range []struct{ cookie, id string }{
		{aliceCookie, alice.Session.ID}, {bobCookie, bob.Session.ID},
	} {
		var page portalConsolePage
		call("list one's own active instance", portalBase, http.MethodPost, resource+"/list", "", item.cookie, struct{}{}, &page, http.StatusOK)
		if len(page.Sessions) != 1 || page.Sessions[0].Project != project ||
			page.Sessions[0].ID != item.id || page.Sessions[0].State != "active" {
			t.Fatal("the shared grant did not isolate the Portal accounts")
		}
	}

	checkDirect := func(stage string, issued portalConsoleIssue) {
		t.Helper()
		var actor identity
		call(stage, hubBase, http.MethodGet, api+"/whoami", issued.Token, "", nil, &actor, http.StatusOK)
		if actor.ID != issued.Session.ID || actor.Project != project || actor.Scope != "write" || actor.Owner || actor.ID == writer.ID {
			t.Fatalf("%s: direct access did not authenticate as the issued instance", stage)
		}
	}
	checkDirect("authenticate Alice directly", alice)
	checkDirect("authenticate Bob directly", bob)
	taskBody := map[string]string{"project": project, "title": "Work from a managed console", "request_id": "real-managed-e2e-task"}
	call("write a task directly with Alice's credential", hubBase, http.MethodPost, api+"/tasks/create", alice.Token, "", taskBody, nil, http.StatusOK)

	revoke := map[string]string{"instance_id": alice.Session.ID}
	call("deny cross-account revocation", portalBase, http.MethodPost, resource+"/revoke", "", bobCookie, revoke, nil, http.StatusNotFound)
	checkDirect("Alice remains active after Bob's rejected revoke", alice)
	var revoked portalConsoleSession
	call("revoke Alice's instance", portalBase, http.MethodPost, resource+"/revoke", "", aliceCookie, revoke, &revoked, http.StatusOK)
	if revoked.ID != alice.Session.ID || revoked.State != "revoked" {
		t.Fatal("the authorized revocation did not end the intended instance")
	}
	call("reject Alice's old credential", hubBase, http.MethodGet, api+"/whoami", alice.Token, "", nil, nil, http.StatusUnauthorized)
	call("reject a task write using Alice's old credential", hubBase, http.MethodPost, api+"/tasks/create", alice.Token, "", taskBody, nil, http.StatusUnauthorized)
	checkDirect("Bob remains independently active", bob)
	var history portalConsolePage
	call("read Alice's revoked instance history", portalBase, http.MethodPost, resource+"/list", "", aliceCookie, struct{}{}, &history, http.StatusOK)
	if len(history.Sessions) != 1 || history.Sessions[0].ID != alice.Session.ID || history.Sessions[0].State != "revoked" {
		t.Fatal("revoked instance history is missing from the authorized account")
	}
	denyBob.Store(true)
	call("deny list after Execution project access loss", portalBase, http.MethodPost, resource+"/list", "", bobCookie, struct{}{}, nil, http.StatusForbidden)
}

func startManagedConsoleTestHub(t *testing.T, binary, dir, db, owner, bridgeFile, keyFile string) *url.URL {
	t.Helper()
	env := []string{"MANTIS_OWNER_TOKEN=" + owner, "MANTIS_CONSOLE_PORTAL_KEY_FILE=" + bridgeFile,
		"MANTIS_CONTENT_KEY_FILE=" + keyFile, "TMPDIR=" + dir}
	initCtx, cancelInit := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancelInit()
	initHub := exec.CommandContext(initCtx, binary, "init", "-driver", "sqlite", "-db", db)
	var initDiagnostic managedHubDiagnostic
	initHub.Dir, initHub.Env, initHub.Stderr = dir, env, &initDiagnostic
	if err := initHub.Run(); err != nil {
		t.Fatalf("real Hub initialization failed (%s): %s", managedHubExit(err), initDiagnostic.summary())
	}
	// Deliberately inherit the test runner's process group so an outer guard
	// can terminate the Hub and its test together.
	hub := exec.CommandContext(t.Context(), binary, "serve", "-driver", "sqlite", "-db", db,
		"-listen", "127.0.0.1:0", "-print-address", "-parent-stdin")
	var startupDiagnostic managedHubDiagnostic
	hub.Dir, hub.Env, hub.Stderr, hub.WaitDelay = dir, env, &startupDiagnostic, 5*time.Second
	stdin, err := hub.StdinPipe()
	if err != nil {
		t.Fatal("could not bind Hub lifetime to test stdin")
	}
	defer func() {
		if hub.Process == nil {
			_ = stdin.Close()
		}
	}()
	hub.Cancel = stdin.Close
	stdout, output, err := os.Pipe()
	if err != nil {
		t.Fatal("could not read the real Hub address")
	}
	hub.Stdout = output
	if err := hub.Start(); err != nil {
		_ = output.Close()
		_ = stdout.Close()
		t.Fatal("could not start the real Hub")
	}
	_ = output.Close()
	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = hub.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		_ = stdin.Close()
		select {
		case <-done:
			return
		case <-time.After(2 * time.Second):
			_ = hub.Process.Signal(syscall.SIGTERM)
		}
		select {
		case <-done:
			return
		case <-time.After(2 * time.Second):
			_ = hub.Process.Kill()
		}
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("the fixture could not reap its Hub process")
		}
	})
	address := make(chan string, 1)
	go func() {
		defer stdout.Close()
		reader := bufio.NewReader(io.LimitReader(stdout, 128))
		line, _ := reader.ReadString('\n')
		address <- line
		_, _ = io.Copy(io.Discard, stdout)
	}()
	failStartup := func(stage string) {
		t.Helper()
		select {
		case <-done:
			t.Fatalf("%s (%s): %s", stage, managedHubExit(waitErr), startupDiagnostic.summary())
		case <-time.After(time.Second):
			t.Fatalf("%s (process exit pending): %s", stage, startupDiagnostic.summary())
		}
	}
	select {
	case line := <-address:
		if len(line) == 0 || line[len(line)-1] != '\n' {
			failStartup("real Hub did not announce its listener")
		}
		host, port, err := net.SplitHostPort(line[:len(line)-1])
		number, numericErr := strconv.Atoi(port)
		if err != nil || numericErr != nil || host != "127.0.0.1" || number < 1 || number > 65535 {
			failStartup("real Hub did not announce a loopback listener")
		}
		return &url.URL{Scheme: "http", Host: net.JoinHostPort(host, port)}
	case <-done:
		failStartup("real Hub exited before readiness")
	case <-time.After(15 * time.Second):
		failStartup("real Hub did not become ready")
	}
	return nil
}

const managedHubDiagnosticLimit = 8 << 10

// Hold only the tail so a migration or a panic cannot flood fixture memory.
// Raw child stderr is never reported, even if it included a secret or path.
type managedHubDiagnostic struct {
	mu   sync.Mutex
	tail []byte
}

func (d *managedHubDiagnostic) Write(chunk []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(chunk) >= managedHubDiagnosticLimit {
		d.tail = append(d.tail[:0], chunk[len(chunk)-managedHubDiagnosticLimit:]...)
	} else {
		if over := len(d.tail) + len(chunk) - managedHubDiagnosticLimit; over > 0 {
			copy(d.tail, d.tail[over:])
			d.tail = d.tail[:len(d.tail)-over]
		}
		d.tail = append(d.tail, chunk...)
	}
	return len(chunk), nil
}

func (d *managedHubDiagnostic) summary() string {
	d.mu.Lock()
	childLog := string(d.tail)
	d.mu.Unlock()
	cause := "child stderr had no recognized startup cause"
	for _, diagnostic := range []struct{ marker, cause string }{
		{"$HOME is not defined", "no fixture content keyring or user configuration directory"},
		{"%AppData% is not defined", "no fixture content keyring or user configuration directory"},
		{"Hub content keyring must be a private regular file", "fixture content keyring permissions are invalid"},
		{"invalid Hub content keyring format", "fixture content keyring format is invalid"},
		{"the active Hub content key is missing", "fixture keyring lacks the active content key"},
		{"invalid key ID or key material in the Hub content keyring", "fixture keyring contains invalid content key material"},
		{"invalid Portal console bridge key file", "Portal bridge key file failed validation"},
		{"the Portal console bridge credential must be separate", "Portal bridge key duplicates a Hub credential"},
		{"Portal console self-service requires SQLite migration 066", "the SQLite binary lacks managed-console migration 066"},
		{"Hub database must be a private regular file", "SQLite fixture database permissions are invalid"},
		{"no such table: managed_console_sessions", "managed-console session table was not installed"},
		{"database is locked", "SQLite fixture database is locked"},
		{"database or disk is full", "SQLite fixture storage is full"},
		{"MANTIS_OWNER_TOKEN must have at least", "the Hub owner credential failed validation"},
		{"the configured Owner credential does not match", "the SQLite return owner proof failed verification"},
		{" conflicts with pattern ", "Hub HTTP route registration has a conflicting pattern"},
		{"address already in use", "loopback listener is already in use"},
		{"listen tcp", "the loopback listener could not be opened"},
		{"Hub database migration audit failed", "the Hub database audit failed"},
		{"panic:", "the Hub panicked before readiness"},
	} {
		if strings.Contains(childLog, diagnostic.marker) {
			cause = diagnostic.cause
			break
		}
	}
	if index := strings.LastIndex(childLog, "Hub database migration audit passed"); index >= 0 {
		line, _, _ := strings.Cut(childLog[index:], "\n")
		for _, field := range strings.Fields(line) {
			if version, found := strings.CutPrefix(field, "schema_version="); found {
				if n, err := strconv.Atoi(version); err == nil && n > 0 && n <= 999 {
					return fmt.Sprintf("%s (audited SQLite schema %03d)", cause, n)
				}
			}
		}
	}
	return cause
}

func managedHubExit(err error) string {
	if err == nil {
		return "exit code 0"
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return fmt.Sprintf("exit code %d", exit.ExitCode())
	}
	return "process error"
}

func TestManagedConsoleHubStartupDiagnosticRedactsChildOutput(t *testing.T) {
	var diagnostic managedHubDiagnostic
	const secret = "private-fixture-token"
	_, _ = diagnostic.Write(bytes.Repeat([]byte(secret), managedHubDiagnosticLimit))
	_, _ = diagnostic.Write([]byte(" INFO Hub database migration audit passed schema_version=63 token=" + secret + "\n"))
	_, _ = diagnostic.Write([]byte(" ERROR error=Portal console self-service requires SQLite migration 066 addr=private-host " + secret))
	if got := diagnostic.summary(); got != "the SQLite binary lacks managed-console migration 066 (audited SQLite schema 063)" {
		t.Fatal("unexpected redacted startup classification")
	}
	if len(diagnostic.tail) != managedHubDiagnosticLimit {
		t.Fatal("startup diagnostic tail was not bounded")
	}
	var unknown managedHubDiagnostic
	_, _ = unknown.Write([]byte("error=" + secret))
	if unknown.summary() != "child stderr had no recognized startup cause" {
		t.Fatal("unrecognized child text was returned to the test log")
	}
}
