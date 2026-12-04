// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mantis.local/mantis/hub"
)

func TestApprovalEnrollment(t *testing.T) {
	ctx := t.Context()
	var clock atomic.Int64
	clock.Store(time.Now().UnixMilli())
	db := filepath.Join(t.TempDir(), "hub.sqlite")
	open := func() (*hub.Store, http.Handler) {
		store, err := hub.Open(db, hub.Options{Now: func() time.Time { return time.UnixMilli(clock.Load()) }})
		requireNoError(t, err)
		t.Cleanup(func() { _ = store.Close() })
		requireNoError(t, store.Init(ctx))
		api, err := hub.NewHandler(store, ownerToken)
		requireNoError(t, err)
		return store, api
	}
	a, first := open()
	_, peer := open()
	owner, err := a.Authenticate(ctx, ownerToken, ownerToken)
	requireNoError(t, err)
	_, err = a.CreateProject(ctx, owner, hub.Project{ID: "demo"})
	requireNoError(t, err)
	_, err = a.CreateProject(ctx, owner, hub.Project{ID: "other"})
	requireNoError(t, err)
	observer, err := a.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "Observer", Scope: "read"})
	requireNoError(t, err)

	request := func(api http.Handler, method, path, token string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, method, hub.APIPrefix+path, bytes.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		response := httptest.NewRecorder()
		api.ServeHTTP(response, req)
		return response
	}
	expect := func(api http.Handler, method, path, token string, body any, status int) *httptest.ResponseRecorder {
		t.Helper()
		raw, err := json.Marshal(body)
		requireNoError(t, err)
		response := request(api, method, path, token, raw)
		if response.Code != status {
			t.Fatalf("%s %s returned %d, want %d", method, path, response.Code, status)
		}
		return response
	}
	const inbox = "/projects/demo/registrations"
	const registration = "/agents/registrations"
	const proof = "2dd86a6eeeee3af0683df942bdfce5c00c1bc5a33e0af5a5c7249bb2f36a588d"
	invite := func() string {
		t.Helper()
		var issued hub.EnrollCode
		response := expect(first, "POST", "/agents/enrollment/approval", ownerToken, hub.AgentInput{Project: "demo", Scope: "write"}, 200)
		requireNoError(t, json.Unmarshal(response.Body.Bytes(), &issued))
		if !issued.Expires.Equal(time.UnixMilli(clock.Load()).Add(24 * time.Hour)) {
			t.Fatal("invite does not have the default 24-hour validity")
		}
		return issued.Code
	}
	begin := func(code string) string {
		t.Helper()
		response := expect(peer, "POST", registration, "", map[string]string{"code": code, "name": "New worker", "proof": proof}, 200)
		var ref map[string]string
		requireNoError(t, json.Unmarshal(response.Body.Bytes(), &ref))
		id := ref["registration_id"]
		if id == "" || len(ref) != 1 {
			t.Fatal("pending response must contain only the registration reference")
		}
		return id
	}
	claim := func(id, providedProof string) map[string]string {
		return map[string]string{"registration_id": id, "proof": providedProof}
	}
	decision := func(api http.Handler, id, verdict string, status int) {
		t.Helper()
		expect(api, "POST", inbox+"/"+id+"/decision", ownerToken, map[string]string{"decision": verdict}, status)
	}

	code := invite()
	expect(peer, "POST", "/agents/enroll", "", hub.EnrollInput{Code: code, Name: "Bypass"}, 401)
	id := begin(code)
	expect(first, "POST", registration, "", map[string]string{"code": code, "name": "Replay", "proof": proof}, 401)
	expect(first, "POST", registration+"/claim", "", claim(id, proof), 409)
	expect(first, "POST", registration+"/claim", "", claim(id, strings.Repeat("0", 64)), 401)
	expect(peer, "GET", inbox, observer.Token, nil, 403)
	expect(peer, "POST", inbox+"/"+id+"/decision", observer.Token, map[string]string{"decision": "approve"}, 403)
	expect(first, "POST", "/projects/other/registrations/"+id+"/decision", ownerToken, map[string]string{"decision": "approve"}, 404)
	list := expect(peer, "GET", inbox, ownerToken, nil, 200).Body.String()
	if !strings.Contains(list, id) || !strings.Contains(list, "pending") || strings.Contains(list, proof) || strings.Contains(list, code) {
		t.Fatal("registration inbox must show the pending request and omit secrets")
	}
	decision(peer, id, "approve", 200)
	decision(first, id, "approve", 409)
	raw, err := json.Marshal(claim(id, proof))
	requireNoError(t, err)
	responses := make(chan *httptest.ResponseRecorder, 2)
	for _, api := range []http.Handler{first, peer} {
		go func() { responses <- request(api, "POST", registration+"/claim", "", raw) }()
	}
	var issued hub.IssuedAgent
	claims := 0
	for range 2 {
		response := <-responses
		switch response.Code {
		case 200:
			claims++
			requireNoError(t, json.Unmarshal(response.Body.Bytes(), &issued))
		case 409:
		default:
			t.Fatalf("credential claim returned HTTP %d", response.Code)
		}
	}
	if claims != 1 || issued.ID != id || issued.Expires.Sub(time.UnixMilli(clock.Load())) != 30*24*time.Hour {
		t.Fatal("exactly one valid credential must use the original registration identity")
	}
	var who hub.IdentityReport
	requireNoError(t, json.Unmarshal(expect(peer, "GET", "/whoami", issued.Token, nil, 200).Body.Bytes(), &who))
	if who.ID != id {
		t.Fatal("issued credential resolves to a different Agent")
	}
	server := httptest.NewServer(peer)
	t.Cleanup(server.Close)
	mcpIdentity := exercise[hub.IdentityReport](t, connect(t, server.URL, issued.Token), "whoami", hub.PresenceInput{})
	if mcpIdentity.ID != id {
		t.Fatal("MCP did not return the approved registration identity")
	}
	var task hub.Task
	requireNoError(t, json.Unmarshal(expect(first, "POST", "/tasks/create", ownerToken,
		map[string]string{"project": "demo", "title": "Registered Agent work", "request_id": "registered-agent"}, 200).Body.Bytes(), &task))
	var lease hub.Claim
	requireNoError(t, json.Unmarshal(expect(peer, "POST", "/tasks/claim", issued.Token,
		map[string]string{"project": "demo", "task_id": task.ID, "request_id": "claim-registered"}, 200).Body.Bytes(), &lease))
	var detail hub.TaskDetail
	requireNoError(t, json.Unmarshal(expect(first, "POST", "/tasks/notes", issued.Token,
		hub.TaskNoteInput{Project: "demo", TaskID: task.ID, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration,
			Kind: "decision", Body: "Recorded under the approved Agent"}, 200).Body.Bytes(), &detail))
	if len(detail.Notes) == 0 || detail.Notes[len(detail.Notes)-1].Author != id {
		t.Fatal("task note has a different author from the registration")
	}

	rejected := begin(invite())
	decision(first, rejected, "reject", 200)
	expect(peer, "POST", registration+"/claim", "", claim(rejected, proof), 409)
	expired := begin(invite())
	expiredUnclaimed := begin(invite())
	decision(first, expiredUnclaimed, "approve", 200)
	clock.Add((24*time.Hour + time.Millisecond).Milliseconds())
	decision(peer, expired, "approve", 409)
	expect(first, "POST", registration+"/claim", "", claim(expired, proof), 409)
	count, err := a.ExpireRegistrations(ctx)
	requireNoError(t, err)
	if count != 1 {
		t.Fatalf("scheduled expiry must close the unclaimed approval, got %d", count)
	}
	expect(first, "POST", registration+"/claim", "", claim(expiredUnclaimed, proof), 409)
	audit := expect(peer, "GET", "/projects/demo/events", observer.Token, nil, 200).Body.String()
	for _, kind := range []string{"registration_pending", "registration_approved", "registration_rejected", "registration_expired", "registration_claimed"} {
		if !strings.Contains(audit, kind) {
			t.Errorf("missing audit event %s", kind)
		}
	}
	for _, private := range []string{proof, code, issued.Token, "New worker"} {
		if strings.Contains(audit, private) {
			t.Error("the project event audit contains a private value")
		}
	}
}
