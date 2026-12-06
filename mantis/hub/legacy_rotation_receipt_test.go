// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLegacyRotationRecoversCommittedCredentialWithoutAnotherRotation(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "legacy-rotation"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	base := "/agents/" + agent.ID
	const key = "legacy-first-rotation"
	path := base + "/rotate?request_id=" + key
	post := func(ctx context.Context, store *Store, path, bearer, body string, status int, code string) []byte {
		t.Helper()
		handler, err := NewHandler(store, ownerCommandReceiptFixtureKey)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, APIPrefix+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+bearer)
		reply := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
		handler.ServeHTTP(reply, req)
		if reply.Code != status || (status == 0 && reply.Body.Len() != 0) || (code != "" && !strings.Contains(reply.Body.String(), code)) {
			t.Fatalf("expected HTTP %d %s, received HTTP %d", status, code, reply.Code)
		}
		return reply.Body.Bytes()
	}
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	post(interrupted, fail(cancel), path, ownerCommandReceiptFixtureKey, "", 0, "")
	if interrupted.Err() == nil {
		t.Fatal("the fixture did not interrupt the response after the commit")
	}
	var legacy IssuedAgent
	if err := json.Unmarshal(post(ctx, peer, path, ownerCommandReceiptFixtureKey, "", 200, ""), &legacy); err != nil {
		t.Fatal(err)
	}
	var full AgentCredentialStatus
	if err := json.Unmarshal(post(ctx, writer, base+"/credentials/rotate", ownerCommandReceiptFixtureKey,
		`{"request_id":"`+key+`"}`, 200, ""), &full); err != nil {
		t.Fatal(err)
	}
	if legacy.Token == "" || legacy.Token != full.Token || !legacy.Expires.Equal(full.Expires) || full.Generation != 2 {
		t.Fatal("both routes must recover the same initial rotation and expiry")
	}
	post(ctx, peer, base+"/credentials/rotate", ownerCommandReceiptFixtureKey, `{"request_id":"`+key+`","grace_seconds":1}`, 409, "CONFLICT")
	post(ctx, peer, path, legacy.Token, "", 403, "FORBIDDEN")
	if _, err := peer.Authenticate(ctx, agent.Token, ownerCommandReceiptFixtureKey); err == nil {
		t.Fatal("the old credential survived immediate rotation")
	}
	page, err := peer.Events(ctx, owner, project, 0)
	if err != nil {
		t.Fatal(err)
	}
	rotations := 0
	for _, entry := range page.Items {
		if entry.Kind == "agent_credential_rotated" && entry.Actor == agent.ID {
			rotations++
		}
	}
	if rotations != 1 {
		t.Fatalf("expected one rotation event after the original commit and replays, got %d", rotations)
	}
	post(ctx, writer, base+"/rotate", ownerCommandReceiptFixtureKey, "", 200, "")
	post(ctx, peer, path, ownerCommandReceiptFixtureKey, "", 409, "CONFLICT")
}
