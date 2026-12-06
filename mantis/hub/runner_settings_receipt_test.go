// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRunnerBinding_RecoversOriginalVersionAfterCommitResponseLoss(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "runner-receipt-project"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	const input = `{"project":"runner-receipt-project","base_url":"https://runner.example","platform_project":"testing","workflow_id":"run-tests","runner_id":"runner-a","enabled":true,"request_id":"original-runner"}`
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	postRunnerSettings(t, interrupted, fail(cancel), "/dispatches/bindings", input, 0, "")
	original := postRunnerSettings(t, ctx, peer, "/dispatches/bindings", input, 200, `"version":1`)

	latest, err := writer.PutDispatchBinding(ctx, owner, DispatchBinding{Project: project, BaseURL: "https://runner.example",
		PlatformProject: "testing", WorkflowID: "run-tests", RunnerID: "runner-b", Enabled: true})
	if err != nil || latest.Version != 2 {
		t.Fatalf("expected Runner binding version 2, got %+v (%v)", latest, err)
	}
	if replay := postRunnerSettings(t, ctx, peer, "/dispatches/bindings", input, 200, `"version":1`); replay != original {
		t.Fatalf("expected original binding response, got %s", replay)
	}
	postRunnerSettings(t, ctx, peer, "/dispatches/bindings", strings.Replace(input, "runner-a", "runner-c", 1), 409, "CONFLICT")
	var runner string
	var version, events int
	if err := peer.db.QueryRowContext(ctx, `SELECT runner_id,version,(SELECT count(*) FROM events WHERE project=? AND kind='dispatch_binding_updated')
		FROM dispatch_bindings WHERE project=?`, project, project).Scan(&runner, &version, &events); err != nil || runner != "runner-b" || version != 2 || events != 2 {
		t.Fatalf("historical replay changed the binding or audit: %s, version %d, events %d (%v)", runner, version, events, err)
	}
}

func TestRunnerAutoPolicy_RecoversOriginalPinWithoutReenablingDispatch(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "runner-policy-receipt"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	binding, err := writer.PutDispatchBinding(ctx, owner, DispatchBinding{Project: project, BaseURL: "https://runner.example",
		PlatformProject: "testing", WorkflowID: "run-tests", RunnerID: "runner-a", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Fixture Worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	const route = "/dispatches/auto-policy"
	input := fmt.Sprintf(`{"project":%q,"binding_id":%q,"agent_id":%q,"enabled":true,"request_id":"original-auto-policy"}`, project, binding.ID, agent.ID)
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	postRunnerSettings(t, interrupted, fail(cancel), route, input, 0, "")
	original := postRunnerSettings(t, ctx, peer, route, input, 200, `"binding_version":1`)
	if _, err := writer.PutAutoDispatchPolicy(ctx, owner, AutoDispatchPolicy{Project: project}); err != nil {
		t.Fatal(err)
	}
	if replay := postRunnerSettings(t, ctx, peer, route, input, 200, `"enabled":true`); replay != original {
		t.Fatalf("expected original policy response, got %s", replay)
	}
	postRunnerSettings(t, ctx, peer, route, strings.Replace(input, `"enabled":true`, `"enabled":false`, 1), 409, "CONFLICT")
	state, err := peer.AutoDispatchPolicy(ctx, owner, project)
	if err != nil || state.Enabled || state.BindingID != binding.ID || state.BindingVersion != 1 {
		t.Fatalf("historical policy replay changed the current configuration: %+v (%v)", state, err)
	}
	var events int
	if err := peer.db.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE project=? AND kind LIKE 'dispatch_auto_%'`, project).Scan(&events); err != nil || events != 2 {
		t.Fatalf("historical replay duplicated an audit event: %d (%v)", events, err)
	}
}

func postRunnerSettings(t *testing.T, ctx context.Context, store *Store, path, payload string, status int, expected string) string {
	t.Helper()
	handler, err := NewHandler(store, ownerCommandReceiptFixtureKey)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, APIPrefix+path, strings.NewReader(payload))
	request.Header.Set("Authorization", "Bearer "+ownerCommandReceiptFixtureKey)
	request.Header.Set("Content-Type", "application/json")
	reply := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
	handler.ServeHTTP(reply, request)
	body := reply.Body.String()
	if reply.Code != status || (status == 0 && body != "") || !strings.Contains(body, expected) {
		t.Fatalf("expected HTTP %d %s, got %d %s", status, expected, reply.Code, body)
	}
	return body
}
