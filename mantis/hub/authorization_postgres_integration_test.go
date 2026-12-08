//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
	pg "mantis.local/mantis/hub/storage/postgres"
)

func TestPostgresMCPDiscoveryRejectsAnIdentityRevokedAfterAuthentication(t *testing.T) {
	ctx := t.Context()
	dsn := os.Getenv("MANTIS_POSTGRES_AUTHORIZATION_TEST_DSN")
	endpoint, err := url.Parse(dsn)
	if err != nil || endpoint.Hostname() != "127.0.0.1" || endpoint.Path != "/mantis_test_authorization" ||
		endpoint.Query().Get("sslmode") != "verify-full" {
		t.Fatal("a dedicated local PostgreSQL authorization fixture with verify-full is required")
	}
	open := func() *pg.Schema {
		t.Helper()
		schema, err := pg.Open(ctx, dsn, pg.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = schema.Close() })
		return schema
	}
	first, peer := open(), open()
	if _, err := first.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	const tenant = "authorization-test"
	ownerToken := randomID("owner_")
	source, err := NewPostgresRuntime(ctx, first, tenant, ownerToken, "")
	if err != nil {
		t.Fatal(err)
	}
	owner, err := source.authenticate(ctx, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.createProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	worker, err := source.createAgent(ctx, owner, AgentInput{Project: "demo", Name: "Agent worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	const listTools = `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`
	handler := source.Handler()
	allowed := inFlightRequest(t, handler, hubMCPPath, worker.Token, listTools, func() {})
	if allowed.Code != 200 || !strings.Contains(allowed.Body.String(), `"name":"next_task"`) {
		t.Fatalf("active credential could not discover the permitted tool, HTTP %d", allowed.Code)
	}
	denied := inFlightRequest(t, handler, hubMCPPath, worker.Token, listTools, func() {
		if err := peer.RevokeRuntimeAgent(ctx, tenant, ownerToken, worker.ID); err != nil {
			t.Fatal(err)
		}
	})
	if denied.Code != 200 || !strings.Contains(denied.Body.String(), "UNAUTHORIZED") ||
		strings.Contains(denied.Body.String(), `"name":"next_task"`) {
		t.Fatalf("revoked identity retained MCP discovery, HTTP %d", denied.Code)
	}

	t.Run("keyed presence replay returns through REST and MCP during a project write lock", func(t *testing.T) {
		worker, err := source.createAgent(ctx, owner, AgentInput{Project: "demo", Name: "Presence worker", Scope: "write"})
		if err != nil {
			t.Fatal(err)
		}
		const report = `{"machine":"workstation","model":"model-a","request_id":"presence-replay"}`
		call := func(path, body string) string {
			t.Helper()
			requestCtx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			r := httptest.NewRequestWithContext(requestCtx, http.MethodPost, path, strings.NewReader(body))
			r.Header.Set("Authorization", "Bearer "+worker.Token)
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Accept", "application/json, text/event-stream")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != http.StatusOK {
				t.Fatalf("presence request to %s returned HTTP %d", path, w.Code)
			}
			return w.Body.String()
		}
		var initial IdentityReport
		if err := json.Unmarshal([]byte(call(APIPrefix+"/whoami", report)), &initial); err != nil || initial.PresenceReceipt == nil {
			t.Fatalf("missing initial presence receipt: %v", err)
		}
		locker, err := pgxpool.New(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer locker.Close()
		held, err := locker.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = held.Rollback(context.Background()) }()
		if _, err := held.Exec(ctx, `SELECT id FROM mantis.projects WHERE tenant_id=$1 AND id='demo' FOR NO KEY UPDATE`, tenant); err != nil {
			t.Fatal(err)
		}
		var replay IdentityReport
		if err := json.Unmarshal([]byte(call(APIPrefix+"/whoami", report)), &replay); err != nil ||
			replay.PresenceReceipt == nil || *replay.PresenceReceipt != *initial.PresenceReceipt {
			t.Fatalf("REST did not replay the original presence receipt: %v", err)
		}
		payload := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"whoami","arguments":` + report + `}}`
		result := call(hubMCPPath, payload)
		if !strings.Contains(result, `"presence_receipt"`) || !strings.Contains(result, initial.PresenceReceipt.Reported.Format(time.RFC3339Nano)) ||
			strings.Contains(result, `"isError":true`) {
			t.Fatal("MCP did not return the original presence receipt")
		}
	})

	t.Run("scoped edit cannot commit after its exact credential is revoked", func(t *testing.T) {
		worker, err := source.createAgent(ctx, owner, AgentInput{Project: "demo", Name: "scoped writer", Scope: "write"})
		if err != nil {
			t.Fatal(err)
		}
		task, err := source.createTask(ctx, owner, CreateTaskInput{Project: "demo", RequestID: "scoped-revoke-task",
			TaskDraft: TaskDraft{Title: "Original title"}})
		if err != nil {
			t.Fatal(err)
		}
		issued, err := source.IssueCredential(ctx, owner, worker.ID, IssueCredentialInput{Label: "Exact task",
			Permissions: []storage.CredentialPermission{{Resource: "task", ResourceID: task.ID, Action: "update", Channel: "rest"}}})
		if err != nil {
			t.Fatal(err)
		}
		payload := fmt.Sprintf(`{"project":"demo","task_id":%q,"expected_version":%d,"title":"Must not commit","request_id":"scoped-after-revoke"}`, task.ID, task.Version)
		response := inFlightRequest(t, handler, APIPrefix+"/tasks/update", issued.Token, payload, func() {
			if err := peer.RevokeRuntimeCredential(ctx, storage.RuntimeCredentialChange{Tenant: tenant,
				OwnerCredential: ownerToken, AgentID: worker.ID, TokenID: issued.TokenID}); err != nil {
				t.Fatal(err)
			}
		})
		if response.Code != 401 || !strings.Contains(response.Body.String(), "UNAUTHORIZED") {
			t.Fatalf("scoped edit after revocation returned HTTP %d", response.Code)
		}
		current, err := source.getTask(ctx, owner, "demo", task.ID)
		if err != nil || current.Title != task.Title || current.Version != task.Version {
			t.Fatalf("rejected edit changed task %s: %v", task.ID, err)
		}
	})

	t.Run("delegated draft cannot commit after its grant is revoked", func(t *testing.T) {
		const slug = "inflight-rule"
		editor, err := source.createAgent(ctx, owner, AgentInput{Project: "demo", Name: "Planner", Scope: "write"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := source.createRuleSet(ctx, owner, RuleSetInput{Slug: slug, Name: "Delegated rule"}); err != nil {
			t.Fatal(err)
		}
		enabled, expected := true, int64(0)
		grant := RuleGrantInput{RuleGrantActor: RuleGrantActor{Project: "demo", AgentID: editor.ID},
			Resource: ruleSetResource, ResourceID: slug, Action: editRuleDraft, Channel: accessMCP, Enabled: &enabled, ExpectedVersion: &expected}
		if _, err := source.putRuleGrant(ctx, owner, grant); err != nil {
			t.Fatal(err)
		}
		const payload = `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"put_rule_file","arguments":{"rule_set":"inflight-rule","logical_path":"policy.md","body":"Must not commit","expected_version":0}}}`
		response := inFlightRequest(t, handler, hubMCPPath, editor.Token, payload, func() {
			enabled, expected = false, 1
			if _, err := peer.WriteRuntimeRuleGrant(ctx, tenant, ownerToken, grant); err != nil {
				t.Fatal(err)
			}
		})
		if response.Code != 200 || !strings.Contains(response.Body.String(), "FORBIDDEN") {
			t.Fatalf("in-flight draft edit after revocation returned HTTP %d", response.Code)
		}
		current, err := source.readRuleSet(ctx, owner, RuleSetQuery{RuleSet: slug, Draft: true})
		if err != nil || len(current.Files) != 0 {
			t.Fatalf("the rejected in-flight draft changed the rule set: %v", err)
		}
	})

}
