// SPDX-License-Identifier: GPL-3.0-only
package scylladb_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/scylladb"
)

func TestScyllaDirectEnrollmentRecoversTheOriginalActiveCredential(t *testing.T) {
	ctx := t.Context()
	const tenant = "enrollment-tenant"
	const project = "release"
	const owner = "fixture-owner-for-scylla-enrollment"
	store := scylladb.NewRulePublishingTestStore()
	runtime, err := hub.NewTeamTaskRuntime(ctx, ruleRuntimeFixture{store}, tenant, owner, "")
	if err != nil {
		t.Fatal(err)
	}
	key := storage.ProjectKey{Tenant: tenant, Project: project}
	if _, err := store.CreateRuntimeProject(ctx, key, owner, "done"); err != nil {
		t.Fatal(err)
	}
	handler, peer := runtime.Handler(), runtime.Handler()
	post := func(handler http.Handler, path, bearer string, input any, status int, expected string) []byte {
		t.Helper()
		body, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, hub.APIPrefix+path, bytes.NewReader(body))
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		reply := httptest.NewRecorder()
		handler.ServeHTTP(reply, req)
		if reply.Code != status || (expected != "" && !strings.Contains(reply.Body.String(), expected)) {
			t.Fatalf("%s expected HTTP %d %s, got %d", path, status, expected, reply.Code)
		}
		return reply.Body.Bytes()
	}
	const issue = "/agents/enrollment"
	const redeem = "/agents/enroll"
	draft := hub.AgentInput{Project: project, Scope: "write", RequestID: "original-invitation"}
	first := post(handler, issue, owner, draft, 200, "")
	if !bytes.Equal(post(peer, issue, owner, draft, 200, ""), first) {
		t.Fatal("invitation retry changed the code or expiry")
	}
	var invite hub.EnrollCode
	if err := json.Unmarshal(first, &invite); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(peer)
	t.Cleanup(server.Close)
	client := mcp.NewClient(&mcp.Implementation{Name: "enrollment-fixture", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: server.URL + "/mcp",
		DisableStandaloneSSE: true, HTTPClient: &http.Client{Transport: ruleSessionAuth(owner)}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	tool, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "admin_create_enrollment", Arguments: draft})
	if err != nil || tool.IsError {
		t.Fatalf("MCP could not recover the original invitation: %v", err)
	}
	raw, err := json.Marshal(tool.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	var result struct{ Data hub.EnrollCode }
	if err := json.Unmarshal(raw, &result); err != nil || result.Data.Code != invite.Code || !result.Data.Expires.Equal(invite.Expires) {
		t.Fatalf("MCP changed the invitation or expiry: %v", err)
	}
	input := hub.EnrollInput{Code: invite.Code, Name: "Workstation", Proof: strings.Repeat("a4", 32), RequestID: "workstation-enrollment"}
	initial := post(handler, redeem, "", input, 200, "")
	if !bytes.Equal(post(peer, redeem, "", input, 200, ""), initial) {
		t.Fatal("Agent retry changed the issued credential")
	}
	post(peer, issue, owner, draft, 409, "CONFLICT")
	changed := input
	changed.Proof = strings.Repeat("b5", 32)
	post(peer, redeem, "", changed, 401, "UNAUTHORIZED")
	changed = input
	changed.Name = "Another workstation"
	post(peer, redeem, "", changed, 409, "CONFLICT")
	post(peer, redeem, "", hub.EnrollInput{Code: invite.Code, Name: input.Name}, 401, "UNAUTHORIZED")
	var issued hub.IssuedAgent
	if err := json.Unmarshal(initial, &issued); err != nil {
		t.Fatal(err)
	}
	if actor, err := store.AuthenticateRuntime(ctx, tenant, issued.Token); err != nil || actor.ID != issued.ID || actor.Project != project {
		t.Fatalf("new credential did not authenticate to its project: %v", err)
	}
	post(peer, "/agents/"+issued.ID+"/rotate", owner, nil, 200, "")
	post(handler, redeem, "", input, 401, "UNAUTHORIZED")
}
