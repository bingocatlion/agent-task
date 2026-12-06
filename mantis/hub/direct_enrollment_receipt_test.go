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
	"time"
)

func TestDirectEnrollmentRecoversOnlyTheOriginalActiveCredential(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "direct-enrollment"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	invite, err := writer.CreateEnrollment(ctx, owner, AgentInput{Project: project, Scope: "read"})
	if err != nil {
		t.Fatal(err)
	}
	const name = "New workstation"
	const requestID = "workstation-enrollment"
	proof := strings.Repeat("1a", 32)
	post := func(ctx context.Context, store *Store, input map[string]string, status int, code string) []byte {
		t.Helper()
		handler, err := NewHandler(store, ownerCommandReceiptFixtureKey)
		if err != nil {
			t.Fatal(err)
		}
		body, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, APIPrefix+"/agents/enroll", bytes.NewReader(body))
		reply := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
		handler.ServeHTTP(reply, req)
		if reply.Code != status || (status == 0 && reply.Body.Len() != 0) || (code != "" && !strings.Contains(reply.Body.String(), code)) {
			t.Fatalf("expected HTTP %d %s, received HTTP %d %s", status, code, reply.Code, http.StatusText(reply.Code))
		}
		return reply.Body.Bytes()
	}
	input := map[string]string{"code": invite.Code, "name": name, "request_id": requestID, "proof": proof}
	post(ctx, peer, map[string]string{"code": invite.Code, "name": name, "request_id": requestID}, 400, "VALIDATION")
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	post(interrupted, fail(cancel), input, 0, "")
	if interrupted.Err() == nil {
		t.Fatal("the fixture did not interrupt the response after the commit")
	}
	response := post(ctx, peer, input, 200, "")
	var issued IssuedAgent
	if err := json.Unmarshal(response, &issued); err != nil {
		t.Fatal(err)
	}
	if issued.ID == "" || issued.Token == "" || issued.Project != project || issued.Scope != "read" || issued.Name != name {
		t.Fatal("the original credential has incorrect identity or scope")
	}
	if !bytes.Equal(post(ctx, writer, input, 200, ""), response) {
		t.Fatal("a repeated request returned a different credential")
	}
	post(ctx, peer, map[string]string{"code": invite.Code, "name": name}, 401, "UNAUTHORIZED")
	post(ctx, peer, map[string]string{"code": invite.Code, "name": name, "request_id": requestID, "proof": strings.Repeat("2b", 32)}, 401, "UNAUTHORIZED")
	post(ctx, peer, map[string]string{"code": invite.Code, "name": name, "request_id": "another-request", "proof": proof}, 401, "UNAUTHORIZED")
	post(ctx, peer, map[string]string{"code": invite.Code, "name": "Different workstation", "request_id": requestID, "proof": proof}, 409, "CONFLICT")
	originalClock := peer.now
	peer.now = func() time.Time { return invite.Expires.Add(time.Second) }
	post(ctx, peer, input, 401, "UNAUTHORIZED")
	peer.now = originalClock
	page, err := peer.Events(ctx, owner, project, 0)
	if err != nil {
		t.Fatal(err)
	}
	events := 0
	for _, entry := range page.Items {
		if entry.Kind == "agent_enrolled" && entry.Actor == issued.ID {
			events++
		}
	}
	if events != 1 {
		t.Fatalf("expected one enrollment event after the commit and replays, got %d", events)
	}
	if _, err := writer.RotateAgent(ctx, owner, issued.ID); err != nil {
		t.Fatal(err)
	}
	post(ctx, peer, input, 401, "UNAUTHORIZED")
}
