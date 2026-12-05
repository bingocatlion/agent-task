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

func TestScyllaApprovalRequiresOwnerAndOriginalProofAcrossHubHandlers(t *testing.T) {
	ctx := t.Context()
	const tenant, project = "approval-team", "release"
	const owner, member = "fixture-owner-for-scylla-approval", "fixture-member-for-scylla-approval"
	store := scylladb.NewRulePublishingTestStore()
	runtime, err := hub.NewTeamTaskRuntime(ctx, ruleRuntimeFixture{store}, tenant, owner, "")
	if err != nil {
		t.Fatal(err)
	}
	key := storage.ProjectKey{Tenant: tenant, Project: project}
	if _, err := store.CreateRuntimeProject(ctx, key, owner, "done"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, OwnerCredential: owner,
		ID: "member", Name: "Member", Scope: "write", Credential: member}); err != nil {
		t.Fatal(err)
	}
	first, peer := runtime.Handler(), runtime.Handler()
	call := func(handler http.Handler, method, path, bearer string, input any, status int, expected string) []byte {
		t.Helper()
		body, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(ctx, method, hub.APIPrefix+path, bytes.NewReader(body))
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		reply := httptest.NewRecorder()
		handler.ServeHTTP(reply, req)
		if reply.Code != status || (expected != "" && !strings.Contains(reply.Body.String(), expected)) {
			t.Fatalf("%s returned %d, want %d %s", path, reply.Code, status, expected)
		}
		return reply.Body.Bytes()
	}
	const inviteRoute, submitRoute, claimRoute = "/agents/enrollment/approval", "/agents/registrations", "/agents/registrations/claim"
	issue := func(request string) hub.EnrollCode {
		t.Helper()
		var invite hub.EnrollCode
		raw := call(first, "POST", inviteRoute, owner, hub.AgentInput{Project: project, Scope: "read", RequestID: request}, 200, "")
		if err := json.Unmarshal(raw, &invite); err != nil {
			t.Fatal(err)
		}
		return invite
	}
	proof := strings.Repeat("a3", 32)
	submit := func(invite hub.EnrollCode, request string) hub.RegistrationReference {
		t.Helper()
		in := hub.BeginRegistrationInput{EnrollInput: hub.EnrollInput{Code: invite.Code, Name: "Workstation"}, Proof: proof, RequestID: request}
		original := call(first, "POST", submitRoute, "", in, 200, "")
		if got := call(peer, "POST", submitRoute, "", in, 200, ""); !bytes.Equal(got, original) {
			t.Fatal("submission retry changed the reserved registration")
		}
		var reference hub.RegistrationReference
		if err := json.Unmarshal(original, &reference); err != nil {
			t.Fatal(err)
		}
		return reference
	}
	invite := issue("approval-invite")
	call(peer, "POST", "/agents/enroll", "", hub.EnrollInput{Code: invite.Code, Name: "Bypass"}, 401, "UNAUTHORIZED")
	ref := submit(invite, "approval-submit")
	claim := hub.ClaimRegistrationInput{RegistrationReference: ref, Proof: proof, RequestID: "approval-claim"}
	call(first, "POST", claimRoute, "", claim, 409, "CONFLICT")
	inbox := "/projects/" + project + "/registrations"
	decision := inbox + "/" + ref.ID + "/decision"
	approve := hub.RegistrationDecision{Decision: "approve", RequestID: "approval-decision"}
	call(peer, "GET", inbox, member, nil, 403, "FORBIDDEN")
	call(peer, "POST", decision, member, approve, 403, "FORBIDDEN")
	pending := call(peer, "GET", inbox, owner, nil, 200, "pending")
	if bytes.Contains(pending, []byte(proof)) || bytes.Contains(pending, []byte(invite.Code)) {
		t.Fatal("Owner inbox disclosed invitation or proof")
	}
	approved := call(peer, "POST", decision, owner, approve, 200, "approved")
	wrong := claim
	wrong.Proof = strings.Repeat("b4", 32)
	call(first, "POST", claimRoute, "", wrong, 401, "UNAUTHORIZED")
	credential := call(first, "POST", claimRoute, "", claim, 200, "")
	if got := call(peer, "POST", claimRoute, "", claim, 200, ""); !bytes.Equal(got, credential) {
		t.Fatal("claim replay changed the credential")
	}
	if got := call(first, "POST", decision, owner, approve, 200, "approved"); !bytes.Equal(got, approved) {
		t.Fatal("decision replay changed the original approved result")
	}
	server := httptest.NewServer(peer)
	t.Cleanup(server.Close)
	client := mcp.NewClient(&mcp.Implementation{Name: "approval-fixture", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{Endpoint: server.URL + "/mcp",
		DisableStandaloneSSE: true, HTTPClient: &http.Client{Transport: ruleSessionAuth(owner)}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	replayed, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "admin_decide_registration", Arguments: map[string]string{
		"project": project, "registration_id": ref.ID, "decision": "approve", "request_id": approve.RequestID,
	}})
	if err != nil || replayed.IsError {
		t.Fatalf("MCP could not replay the approved decision: %v", err)
	}
	raw, err := json.Marshal(replayed.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	var result struct{ Data hub.AgentRegistration }
	var original hub.AgentRegistration
	if err := json.Unmarshal(approved, &original); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &result); err != nil || result.Data != original {
		t.Fatalf("MCP changed the original approval: %v", err)
	}
	var issued hub.IssuedAgent
	if err := json.Unmarshal(credential, &issued); err != nil || issued.ID != ref.ID || issued.Scope != "read" {
		t.Fatalf("claim did not preserve the approved identity and scope: %v", err)
	}
	call(peer, "GET", "/whoami", issued.Token, nil, 200, ref.ID)
	call(peer, "POST", "/agents/"+issued.ID+"/rotate", owner, nil, 200, "")
	call(first, "POST", claimRoute, "", claim, 409, "CONFLICT")
	rejected := submit(issue("reject-invite"), "reject-submit")
	call(first, "POST", inbox+"/"+rejected.ID+"/decision", owner, hub.RegistrationDecision{Decision: "reject", RequestID: "reject-once"}, 200, "rejected")
	call(peer, "POST", claimRoute, "", hub.ClaimRegistrationInput{RegistrationReference: rejected, Proof: proof, RequestID: "denied-claim"}, 409, "CONFLICT")
}
