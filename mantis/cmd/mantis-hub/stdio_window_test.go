// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

func TestStdioWindowAllowsRequestsWithoutParameters(t *testing.T) {
	for _, request := range []mcp.Request{
		&mcp.ServerRequest[*mcp.InitializedParams]{},
		&mcp.ServerRequest[*mcp.ListToolsParams]{},
	} {
		ctx, selected, err := stdioWindowRequest(t.Context(), request, true)
		if ctx != t.Context() || selected || err != nil {
			t.Fatalf("unmarked request %T: selected=%v err=%v", request, selected, err)
		}
	}
}

func TestStdioWindowStripsProofBeforeDecodingAndRejectsControls(t *testing.T) {
	proof := rand.Text() + rand.Text()
	id, err := jsonrpc.MakeID("window-test")
	if err != nil {
		t.Fatal(err)
	}
	for _, method := range []string{"tools/call", "notifications/cancelled", "ping"} {
		req := &jsonrpc.Request{Method: method, ID: id,
			Params: []byte(fmt.Sprintf(`{"_meta":{%q:%q,"progressToken":"safe"},"arguments":{}}`, hub.MCPWindowMeta, proof))}
		if err := takeStdioWindowProof(req); err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(req.Params, []byte(proof)) || !bytes.Contains(req.Params, []byte("progressToken")) {
			t.Fatal("local transport did not replace only the reserved proof")
		}
		if method != "tools/call" && req.Method == method {
			t.Fatal("scoped transport control did not get rejected")
		}
		extra, _ := req.Extra.(*mcp.RequestExtra)
		if method == "tools/call" && (extra == nil || extra.Header.Get(hub.MCPWindowAuthorizationHeader) != "Bearer "+proof) {
			t.Fatal("valid window proof did not reach private request context")
		}
	}
}

func TestSharedStdioWindowsUseIndependentLiveHubInstances(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	store, err := hub.Open(filepath.Join(dir, "hub.db"), hub.Options{})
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
	for _, id := range []string{"demo", "other"} {
		_, err := store.CreateProject(ctx, owner, hub.Project{ID: id})
		must(err)
	}
	account, otherAccount, otherProject := rand.Text()+rand.Text(), rand.Text()+rand.Text(), rand.Text()+rand.Text()
	digest := func(token string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(token))) }
	accounts, err := json.Marshal([]consoleAccount{
		{User: "alice", Project: "demo", Digest: digest(account)},
		{User: "bob", Project: "demo", Digest: digest(otherAccount)},
		{User: "alice", Project: "other", Digest: digest(otherProject)},
	})
	must(err)
	file := filepath.Join(dir, "accounts.json")
	must(os.WriteFile(file, accounts, 0600))
	hubHandler, err := hub.NewHandler(store, ownerToken)
	must(err)
	handler, err := consoleRegistrationHandler(store, ownerToken, file, hubHandler)
	must(err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/mcp" && r.Header.Get(hub.MCPWindowAuthorizationHeader) != "" {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				http.Error(w, "could not read request", http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			proof := strings.TrimPrefix(r.Header.Get(hub.MCPWindowAuthorizationHeader), "Bearer ")
			if bytes.Contains(body, []byte(proof)) {
				t.Error("window proof leaked into the forwarded tool metadata")
			}
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	group := rand.Text()
	register := func(key, group string) hub.IssuedAgent {
		t.Helper()
		api, err := newClient(server.URL, key)
		must(err)
		var issued hub.IssuedAgent
		must(api.postWithReceipt(ctx, "/console/sessions", consoleRegistration{Session: group, Nonce: rand.Text()}, &issued))
		return issued
	}
	root, first, second := register(account, group), register(account, group), register(account, group)
	wrongSession := register(account, rand.Text())
	wrongAccount := register(otherAccount, group)
	wrongProject := register(otherProject, group)

	connect := func(bearer string) *mcp.ClientSession {
		t.Helper()
		transport := &mcp.StreamableClientTransport{Endpoint: server.URL + "/mcp",
			HTTPClient:           &http.Client{Transport: bearerTransport{bearer}, Timeout: 10 * time.Second},
			DisableStandaloneSSE: true, MaxRetries: -1}
		connection, err := mcp.NewClient(&mcp.Implementation{Name: "http-host", Version: "1"}, nil).Connect(ctx, transport, nil)
		must(err)
		t.Cleanup(func() { _ = connection.Close() })
		return connection
	}
	checkWindowCapability := func(name string, session *mcp.ClientSession) {
		t.Helper()
		value := session.InitializeResult().Capabilities.Experimental[hub.MCPWindowMeta]
		if object, ok := value.(map[string]any); !ok || !hub.SupportsMCPWindows(object) {
			t.Fatalf("%s did not advertise a supported MCP window capability object: %T", name, value)
		}
	}
	remote := connect(root.Token)
	checkWindowCapability("SQLite", remote)
	state := &proxyLeases{active: time.Now(), leases: make(map[string]proxyLease)}
	proxy := newStdioProxyServer(remote, state)
	clientTransport, proxyTransport := mcp.NewInMemoryTransports()
	upstream, err := proxy.Connect(ctx, stdioWindowTransport{proxyTransport}, nil)
	must(err)
	t.Cleanup(func() { _ = upstream.Close() })
	client, err := mcp.NewClient(&mcp.Implementation{Name: "shared-host", Version: "1"}, nil).Connect(ctx, clientTransport, nil)
	must(err)
	t.Cleanup(func() { _ = client.Close() })
	checkWindowCapability("stdio", client)

	who := func(client *mcp.ClientSession, meta mcp.Meta, ctx context.Context) (hub.IdentityReport, error) {
		var identity struct{ Data hub.IdentityReport }
		reply, err := client.CallTool(ctx, &mcp.CallToolParams{Meta: meta, Name: "whoami", Arguments: map[string]any{}})
		if err != nil {
			return identity.Data, err
		}
		if err = stdioToolError(reply); err != nil {
			return identity.Data, err
		}
		body, err := json.Marshal(reply.StructuredContent)
		if err == nil {
			err = json.Unmarshal(body, &identity)
		}
		return identity.Data, err
	}
	primary, err := who(client, nil, ctx)
	must(err)
	if primary.ID != root.ID {
		t.Fatal("legacy request selected a different identity")
	}
	for _, proof := range []string{root.ID, root.Token, wrongSession.Token, wrongAccount.Token, wrongProject.Token} {
		if _, err := who(client, mcp.Meta{hub.MCPWindowMeta: proof}, ctx); err == nil {
			t.Fatal("unrelated bearer or public ID selected an identity")
		}
	}
	if _, err := who(remote, mcp.Meta{hub.MCPWindowMeta: true}, ctx); err == nil {
		t.Fatal("a stripped transport proof defaulted to root")
	}
	if err := client.Ping(ctx, &mcp.PingParams{Meta: mcp.Meta{hub.MCPWindowMeta: first.Token}}); err == nil {
		t.Fatal("marked transport control was accepted")
	}

	windows := []hub.IssuedAgent{first, second}
	tasks := make([]hub.Task, len(windows))
	for i := range windows {
		tasks[i], err = store.CreateTask(ctx, owner, hub.CreateTaskInput{Project: "demo",
			RequestID: fmt.Sprintf("window-fixture-task-%d", i), TaskDraft: hub.TaskDraft{Title: fmt.Sprintf("Task %d", i)}})
		must(err)
	}
	errorsByWindow := make([]error, len(windows))
	var workers sync.WaitGroup
	for i, window := range windows {
		workers.Go(func() {
			meta := mcp.Meta{hub.MCPWindowMeta: window.Token}
			reply, err := client.CallTool(ctx, &mcp.CallToolParams{Name: "claim_task", Meta: meta,
				Arguments: hub.ClaimTaskInput{Project: "demo", TaskID: tasks[i].ID, RequestID: "one-claim-per-window"}})
			if err == nil {
				err = stdioToolError(reply)
			}
			if err != nil {
				errorsByWindow[i] = err
				return
			}
			var claim struct{ Data hub.Claim }
			body, err := json.Marshal(reply.StructuredContent)
			if err == nil {
				err = json.Unmarshal(body, &claim)
			}
			if err != nil || claim.Data.Token == "" {
				errorsByWindow[i] = fmt.Errorf("window %d has no valid claim proof: %v", i, err)
				return
			}
			beat, err := client.CallTool(ctx, &mcp.CallToolParams{Name: "heartbeat", Meta: meta,
				Arguments: hub.HeartbeatInput{LeaseInput: hub.LeaseInput{Project: "demo", TaskID: tasks[i].ID,
					ClaimToken: claim.Data.Token, LeaseGeneration: claim.Data.LeaseGeneration}, RequestID: "window-heartbeat"}})
			if err == nil {
				err = stdioToolError(beat)
			}
			if err != nil {
				errorsByWindow[i] = err
				return
			}
			identity, err := who(client, meta, ctx)
			if err == nil && (identity.ID != window.ID || len(identity.ActiveClaims) != 1 || identity.ActiveClaims[0].TaskID != tasks[i].ID) {
				err = fmt.Errorf("window %d got a different identity or lease", i)
			}
			errorsByWindow[i] = err
		})
	}
	workers.Wait()
	for _, err := range errorsByWindow {
		must(err)
	}
	primary, err = who(client, nil, ctx)
	must(err)
	state.mu.Lock()
	rootLeases := len(state.leases)
	state.mu.Unlock()
	if rootLeases != 0 || len(primary.ActiveClaims) != 0 {
		t.Fatal("a child lease contaminated the root transport or identity")
	}

	end, err := client.CallTool(ctx, &mcp.CallToolParams{Name: "exit_instance",
		Meta: mcp.Meta{hub.MCPWindowMeta: first.Token}, Arguments: map[string]any{}})
	must(err)
	must(stdioToolError(end))
	if _, err := who(client, mcp.Meta{hub.MCPWindowMeta: first.Token}, ctx); err == nil {
		t.Fatal("exited child still used the shared transport")
	}
	stillLive, err := who(client, mcp.Meta{hub.MCPWindowMeta: second.Token}, ctx)
	must(err)
	if stillLive.ID != second.ID {
		t.Fatal("an exited child broke its sibling's connection")
	}
	must(store.RevokeAgent(ctx, owner, root.ID))
	if _, err := who(client, mcp.Meta{hub.MCPWindowMeta: second.Token}, ctx); err == nil {
		t.Fatal("a revoked root admitted a window on the shared transport")
	}
	// A root revocation closes its connection authority. It does not revoke a
	// separate child's preexisting direct instance credential.
	stillLive, err = who(connect(second.Token), nil, ctx)
	must(err)
	if stillLive.ID != second.ID {
		t.Fatal("a root revocation destroyed an independent instance")
	}
}
