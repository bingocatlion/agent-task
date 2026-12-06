// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProjectRuleSettingsRecoverOriginalWritesAfterResponseLoss(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "rule-edit-receipts"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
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
	send := func(t *testing.T, ctx context.Context, handler http.Handler, method, route, payload string, status int, code string) []byte {
		t.Helper()
		request := httptest.NewRequestWithContext(ctx, method, APIPrefix+route, strings.NewReader(payload))
		request.Header.Set("Authorization", "Bearer "+ownerCommandReceiptFixtureKey)
		request.Header.Set("Content-Type", "application/json")
		out := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
		handler.ServeHTTP(out, request)
		if out.Code != status || (status == 0 && out.Body.Len() != 0) || (code != "" && !strings.Contains(out.Body.String(), code)) {
			t.Fatalf("expected HTTP %d %s, got %d %s", status, code, out.Code, out.Body.String())
		}
		return out.Body.Bytes()
	}
	caller := open(peer)
	t.Run("template variables", func(t *testing.T) {
		const route = "/rule-variables"
		const first = `{"project":"rule-edit-receipts","expected_revision":0,"request_id":"variables-original","variables":{"team":"QA","retries":2}}`
		const same = `{"variables":{"retries":2,"team":"QA"},"request_id":"variables-original","expected_revision":0,"project":"rule-edit-receipts"}`
		interrupted, cancel := context.WithCancel(ctx)
		defer cancel()
		send(t, interrupted, open(fail(cancel)), http.MethodPut, route, first, 0, "")
		original := send(t, ctx, caller, http.MethodPut, route, same, 200, "")
		send(t, ctx, caller, http.MethodPut, route, `{"project":"rule-edit-receipts","expected_revision":1,"variables":{"team":"Dev"}}`, 200, "")
		if got := send(t, ctx, caller, http.MethodPut, route, first, 200, ""); !bytes.Equal(got, original) {
			t.Fatalf("historical variables receipt differs: %s", got)
		}
		send(t, ctx, caller, http.MethodPut, route, strings.Replace(first, "QA", "Ops", 1), 409, "CONFLICT")
		send(t, ctx, caller, http.MethodGet, "/projects/"+project+"/rule-variables", "", 200, `"team":"Dev"`)
	})

	t.Run("bind, remove and rebind", func(t *testing.T) {
		if _, err := writer.CreateRuleSet(ctx, owner, RuleSetInput{Slug: "procedure", Name: "Procedure"}); err != nil {
			t.Fatal(err)
		}
		zero := 0
		if _, err := writer.PutRuleFile(ctx, owner, RuleFileInput{RuleSet: "procedure", LogicalPath: "AGENTS.md",
			Body: "Run checks before review.", ExpectedVersion: &zero}); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.ReleaseRuleSet(ctx, owner, RuleSetReleaseInput{RuleSet: "procedure", RequestID: "release-procedure",
			ExpectedRelease: &zero}); err != nil {
			t.Fatal(err)
		}
		const route = "/rule-sets/bindings"
		const bind = `{"project":"rule-edit-receipts","rule_set":"procedure","priority":3,"expected_binding":{"exists":false},"request_id":"binding-original"}`
		interrupted, cancel := context.WithCancel(ctx)
		defer cancel()
		send(t, interrupted, open(fail(cancel)), http.MethodPut, route, bind, 0, "")
		original := send(t, ctx, caller, http.MethodPut, route, bind, 200, `"priority":3`)
		if bytes.Contains(original, []byte("request_id")) {
			t.Fatal("binding response included request metadata")
		}
		const remove = `{"project":"rule-edit-receipts","rule_set":"procedure","priority":3,"request_id":"binding-remove"}`
		removed := send(t, ctx, caller, http.MethodDelete, route, remove, 200, "")
		current := strings.Replace(strings.Replace(bind, `"priority":3`, `"priority":7`, 1), "binding-original", "binding-new", 1)
		send(t, ctx, caller, http.MethodPut, route, current, 200, `"priority":7`)
		if got := send(t, ctx, caller, http.MethodDelete, route, remove, 200, ""); !bytes.Equal(got, removed) {
			t.Fatalf("original removal response changed: %s", got)
		}
		if got := send(t, ctx, caller, http.MethodPut, route, bind, 200, ""); !bytes.Equal(got, original) {
			t.Fatalf("original binding response changed: %s", got)
		}
		send(t, ctx, caller, http.MethodPut, route, strings.Replace(bind, `"priority":3`, `"priority":9`, 1), 409, "CONFLICT")
		send(t, ctx, caller, http.MethodDelete, route, strings.Replace(remove, "binding-remove", "binding-original", 1), 409, "CONFLICT")
		bindings, err := writer.ReadRuleManagement(ctx, owner, RuleSetScope{Project: project})
		if err != nil || len(bindings.Bindings) != 1 || bindings.Bindings[0].Priority != 7 {
			t.Fatalf("a historical receipt overwrote the current binding: %+v, %v", bindings.Bindings, err)
		}
	})
}
