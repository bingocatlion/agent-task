// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"mantis.local/mantis/hub"
)

func TestAuthorityCLI_ReplaysCommittedWritesAfterLostReplies(t *testing.T) {
	ctx := t.Context()
	store, err := hub.Open(filepath.Join(t.TempDir(), "hub.sqlite"), hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const token = "synthetic-owner-token-for-cli-authority-receipts"
	t.Setenv("MANTIS_TOKEN", token)
	handler, err := hub.NewHandler(store, token)
	if err != nil {
		t.Fatal(err)
	}
	type attempt struct{ query, request, response string }
	var mu sync.Mutex
	calls := map[string][]attempt{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, r)
		key := r.Method + " " + r.URL.Path
		mu.Lock()
		calls[key] = append(calls[key], attempt{r.URL.RawQuery, string(body), rec.Body.String()})
		first := len(calls[key]) == 1
		mu.Unlock()
		if first && rec.Code == http.StatusOK {
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
	}))
	t.Cleanup(server.Close)
	invoke := func(method, route, command string, output any, flags ...string) {
		t.Helper()
		if err := run(ctx, append([]string{command, "-url", server.URL}, flags...)); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		recorded := append([]attempt(nil), calls[method+" "+hub.APIPrefix+route]...)
		mu.Unlock()
		if len(recorded) != 2 || recorded[0] != recorded[1] {
			t.Fatalf("%s did not retry the original request and recover its exact response (%d attempts)", command, len(recorded))
		}
		if output != nil {
			if err := json.Unmarshal([]byte(recorded[1].response), output); err != nil {
				t.Fatal(err)
			}
		}
	}
	invoke(http.MethodPost, "/projects", "project", nil, "-project", "demo")
	var invitation hub.EnrollCode
	invoke(http.MethodPost, "/agents/enrollment", "enrollment", &invitation, "-project", "demo")
	t.Setenv("MANTIS_ENROLL_CODE", invitation.Code)
	t.Setenv("MANTIS_REGISTRATION_PROOF", strings.Repeat("a", 64))
	var enrolled hub.IssuedAgent
	invoke(http.MethodPost, "/agents/enroll", "enroll", &enrolled, "-name", "First enrollment",
		"-registration-request-id", "original-direct-enrollment")
	if _, err := store.Authenticate(ctx, enrolled.Token, token); err != nil {
		t.Fatalf("the recovered enrollment credential is invalid: %v", err)
	}
	invoke(http.MethodPost, "/agents/enrollment/approval", "enrollment", &invitation, "-project", "demo", "-require-approval")
	t.Setenv("MANTIS_ENROLL_CODE", invitation.Code)
	t.Setenv("MANTIS_REGISTRATION_PROOF", strings.Repeat("b", 64))
	var registration hub.RegistrationReference
	invoke(http.MethodPost, "/agents/registrations", "register", &registration, "-name", "Approved enrollment",
		"-registration-request-id", "original-registration")
	invoke(http.MethodPost, "/projects/demo/registrations/"+registration.ID+"/decision", "registration-decide", nil,
		"-id", registration.ID, "-project", "demo", "-verdict", "approve")
	invoke(http.MethodPost, "/agents/registrations/claim", "registration-claim", &enrolled,
		"-id", registration.ID, "-registration-request-id", "original-registration-claim")
	if _, err := store.Authenticate(ctx, enrolled.Token, token); err != nil {
		t.Fatalf("the recovered approved registration credential is invalid: %v", err)
	}
	var agent, rotated hub.IssuedAgent
	invoke(http.MethodPost, "/agents", "agent", &agent, "-project", "demo", "-name", "Worker")
	path := "/agents/" + agent.ID
	invoke(http.MethodPost, path+"/rotate", "rotate", &rotated, "-id", agent.ID)
	if rotated.ID != agent.ID || rotated.Token == "" || rotated.Token == agent.Token {
		t.Fatal("rotation did not recover a replacement credential for the original Agent")
	}
	mu.Lock()
	rotationQuery := calls["POST "+hub.APIPrefix+path+"/rotate"][0].query
	mu.Unlock()
	params, err := url.ParseQuery(rotationQuery)
	if err != nil || params.Get("request_id") == "" {
		t.Fatal("immediate rotation did not carry a stable request ID")
	}
	var explicitRotation hub.AgentCredentialStatus
	invoke(http.MethodPost, path+"/credentials/rotate", "rotate", &explicitRotation,
		"-id", agent.ID, "-credential-request-id", params.Get("request_id"))
	if explicitRotation.Token != rotated.Token || explicitRotation.Generation != 2 {
		t.Fatal("the explicit rotation entry point did not recover the immediate rotation receipt")
	}
	if _, err := store.Authenticate(ctx, rotated.Token, token); err != nil {
		t.Fatalf("the recovered primary credential is not valid: %v", err)
	}
	var issued, renewed hub.AgentCredentialStatus
	invoke(http.MethodPost, path+"/credentials", "credential-issue", &issued, "-id", agent.ID, "-label", "test workbench")
	invoke(http.MethodPost, path+"/credentials/renew", "credential-renew", &renewed, "-id", agent.ID, "-lifetime-seconds", "5184000")
	if !issued.Independent || issued.TokenID == "" || renewed.Generation != 2 {
		t.Fatal("independent issuance or primary renewal produced an unexpected credential generation")
	}
	invoke(http.MethodDelete, path+"/credentials/"+issued.TokenID, "credential-revoke", nil,
		"-id", agent.ID, "-credential-id", issued.TokenID)
	if _, err := store.Authenticate(ctx, issued.Token, token); err == nil || hub.PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatal("the independent credential remained active after revocation replay")
	}
	owner, err := store.Authenticate(ctx, token, token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "review"}); err != nil {
		t.Fatal(err)
	}
	var grant struct {
		Version int64 `json:"version"`
	}
	invoke(http.MethodPut, path+"/project-grants/review", "project-grant-put", &grant,
		"-id", agent.ID, "-project", "review", "-scope", "read", "-expected-version", "0")
	invoke(http.MethodDelete, path+"/project-grants/review", "project-grant-revoke", nil,
		"-id", agent.ID, "-project", "review", "-expected-version", strconv.FormatInt(grant.Version, 10))
	invoke(http.MethodDelete, path, "revoke", nil, "-id", agent.ID)
	if _, err := store.Authenticate(ctx, rotated.Token, token); err == nil || hub.PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatal("the primary credential remained active after Agent deactivation replay")
	}
}
