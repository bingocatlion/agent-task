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

func TestRuleGrantAndOverrideReceiptsRespectCurrentAuthorization(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "rules"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	editor, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Delegated editor", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	open := func(s *Store) http.Handler {
		t.Helper()
		handler, err := NewHandler(s, ownerCommandReceiptFixtureKey)
		if err != nil {
			t.Fatal(err)
		}
		return handler
	}
	send := func(t *testing.T, ctx context.Context, handler http.Handler, method, path, token, payload string, status int, fragment string) []byte {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, method, APIPrefix+path, strings.NewReader(payload))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		reply := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
		handler.ServeHTTP(reply, req)
		if reply.Code != status || (status == 0 && reply.Body.Len() != 0) || (fragment != "" && !strings.Contains(reply.Body.String(), fragment)) {
			t.Fatalf("expected %s %s to return HTTP %d %s, got %d %s", method, path, status, fragment, reply.Code, reply.Body.String())
		}
		return reply.Body.Bytes()
	}
	caller := open(peer)
	ownerKey := ownerCommandReceiptFixtureKey
	t.Run("Owner override", func(t *testing.T) {
		const ownerProject = "owner-rules"
		if _, err := writer.CreateProject(ctx, owner, Project{ID: ownerProject}); err != nil {
			t.Fatal(err)
		}
		const input = `{"project":"owner-rules","logical_path":"AGENTS.md","body":"Owner rule","expected_version":0,"request_id":"owner-override"}`
		interrupted, cancel := context.WithCancel(ctx)
		defer cancel()
		send(t, interrupted, open(fail(cancel)), http.MethodPut, "/rule-overrides", ownerKey, input, 0, "")
		send(t, ctx, caller, http.MethodPut, "/rule-overrides", ownerKey, input, 200, `"version":1`)
	})
	grant := `{"project":"rules","agent_id":"` + editor.ID + `","resource":"project_rules","resource_id":"rules","action":"edit_override","channel":"rest","enabled":true,"expected_version":0,"request_id":"grant-original"}`
	override := `{"project":"rules","logical_path":"AGENTS.md","body":"Original rule only supplied by the editor","expected_version":0,"request_id":"override-original"}`
	interruptedGrant, cancelGrant := context.WithCancel(ctx)
	defer cancelGrant()
	send(t, interruptedGrant, open(fail(cancelGrant)), http.MethodPut, "/rule-grants", ownerKey, grant, 0, "")
	firstGrant := send(t, ctx, caller, http.MethodPut, "/rule-grants", ownerKey, grant, 200, `"version":1`)
	interruptedOverride, cancelOverride := context.WithCancel(ctx)
	defer cancelOverride()
	send(t, interruptedOverride, open(fail(cancelOverride)), http.MethodPut, "/rule-overrides", editor.Token, override, 0, "")
	first := send(t, ctx, caller, http.MethodPut, "/rule-overrides", editor.Token, override, 200, `"version":1`)
	if bytes.Contains(first, []byte("request_id")) {
		t.Fatal("override response included command metadata")
	}
	send(t, ctx, caller, http.MethodPut, "/rule-overrides", ownerKey,
		`{"project":"rules","logical_path":"AGENTS.md","body":"New owner rule","expected_version":1}`, 200, `"version":2`)
	if got := send(t, ctx, caller, http.MethodPut, "/rule-overrides", editor.Token, override, 200, ""); !bytes.Equal(got, first) {
		t.Fatalf("override replay changed the original response: %s", got)
	}
	send(t, ctx, caller, http.MethodPut, "/rule-overrides", editor.Token, strings.Replace(override, "Original rule", "Changed rule", 1), 409, "CONFLICT")
	send(t, ctx, caller, http.MethodPut, "/rule-grants", ownerKey, strings.Replace(grant, `"enabled":true`, `"enabled":false`, 1), 409, "CONFLICT")
	removed := strings.Replace(strings.Replace(strings.Replace(grant, "grant-original", "grant-revoked", 1),
		`"enabled":true`, `"enabled":false`, 1), `"expected_version":0`, `"expected_version":1`, 1)
	send(t, ctx, caller, http.MethodPut, "/rule-grants", ownerKey, removed, 200, `"version":2`)
	if got := send(t, ctx, caller, http.MethodPut, "/rule-grants", ownerKey, grant, 200, ""); !bytes.Equal(got, firstGrant) {
		t.Fatalf("grant replay changed the original response: %s", got)
	}
	send(t, ctx, caller, http.MethodPut, "/rule-overrides", editor.Token, override, 403, "FORBIDDEN")
	send(t, ctx, caller, http.MethodPost, "/rule-overrides/get", ownerKey,
		`{"project":"rules","logical_path":"AGENTS.md"}`, 200, "New owner rule")

	var body []byte
	var grants, overrides int
	if err := peer.db.QueryRowContext(ctx, `SELECT body,
		(SELECT count(*) FROM events WHERE project='rules' AND kind='rule.grant_changed'),
		(SELECT count(*) FROM events WHERE project='rules' AND kind='project.rules_changed')
		FROM command_receipts WHERE project='rules' AND kind='rule-override-write'`).Scan(&body, &grants, &overrides); err != nil ||
		grants != 2 || overrides != 2 || bytes.Contains(body, []byte("Original rule")) {
		t.Fatalf("rule receipt duplicated an event or retained the old rule document: %d, %d (%v)", grants, overrides, err)
	}

	replacement, err := writer.RotateCredentials(ctx, owner, editor.ID, RotateCredentialInput{})
	if err != nil {
		t.Fatal(err)
	}
	current, err := peer.ListRuleGrants(ctx, owner, RuleGrantActor{Project: project, AgentID: editor.ID})
	if err != nil || len(current) > 1 {
		t.Fatalf("could not read replacement credential grants: %v", err)
	}
	var expectedVersion int64
	if len(current) == 1 {
		expectedVersion = current[0].Version
	}
	regrant := strings.Replace(strings.Replace(grant, "grant-original", "grant-to-replacement", 1),
		`"expected_version":0`, fmt.Sprintf(`"expected_version":%d`, expectedVersion), 1)
	send(t, ctx, caller, http.MethodPut, "/rule-grants", ownerKey, regrant, 200, "")
	send(t, ctx, caller, http.MethodPost, "/rule-overrides/get", replacement.Token,
		`{"project":"rules","logical_path":"AGENTS.md"}`, 200, "New owner rule")
	send(t, ctx, caller, http.MethodPut, "/rule-overrides", replacement.Token, override, 409, "CONFLICT")
	send(t, ctx, caller, http.MethodPut, "/rule-overrides", editor.Token, override, 401, "UNAUTHORIZED")
}
