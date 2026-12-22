//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	pg "mantis.local/mantis/hub/storage/postgres"
)

const postgresManagedRoute = "/console/portal/sessions"

type postgresManagedConsoleFixture struct {
	handler, independent  http.Handler
	direct                *pg.Schema
	sql                   *pgx.Conn
	tenant, owner, bridge string
	sponsor, reader       hub.IssuedAgent
}

func managedConsoleFixtureConfig(t *testing.T, dsn string) *pgx.ConnConfig {
	t.Helper()
	endpoint, err := url.Parse(dsn)
	if err != nil || endpoint.Hostname() != "127.0.0.1" || endpoint.Path != "/mantis_test_managed_console" ||
		endpoint.Query().Get("sslmode") != "verify-full" {
		t.Fatal("use the dedicated local managed console PostgreSQL fixture with verify-full TLS")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil || config.Host != "127.0.0.1" || config.Database != "mantis_test_managed_console" ||
		config.TLSConfig == nil || config.TLSConfig.InsecureSkipVerify || len(config.Fallbacks) != 0 {
		t.Fatal("use the dedicated local managed console PostgreSQL fixture without fallback hosts")
	}
	return config
}

func newPostgresManagedConsoleFixture(t *testing.T) postgresManagedConsoleFixture {
	t.Helper()
	schemaDSN := os.Getenv("MANTIS_POSTGRES_MANAGED_CONSOLE_TEST_DSN")
	if schemaDSN == "" {
		t.Skip("set MANTIS_POSTGRES_MANAGED_CONSOLE_TEST_DSN to the dedicated fixture")
	}
	runtimeDSN := os.Getenv("MANTIS_POSTGRES_MANAGED_CONSOLE_RUNTIME_DSN")
	ctx := t.Context()
	schemaConfig, runtimeConfig := managedConsoleFixtureConfig(t, schemaDSN), managedConsoleFixtureConfig(t, runtimeDSN)
	if schemaConfig.User == runtimeConfig.User || schemaConfig.Port != runtimeConfig.Port {
		t.Fatal("use separate schema and runtime roles on the same fixture")
	}
	f := postgresManagedConsoleFixture{
		tenant: "managed-console-" + rand.Text(), owner: "fixture-owner-" + rand.Text(), bridge: "fixture-bridge-" + rand.Text(),
	}
	var err error
	f.sql, err = pgx.ConnectConfig(ctx, schemaConfig)
	requireNoError(t, err)
	t.Cleanup(func() { _ = f.sql.Close(context.Background()) })
	open := func() *pg.Schema {
		t.Helper()
		backend, err := pg.Open(ctx, runtimeDSN, pg.Options{})
		requireNoError(t, err)
		t.Cleanup(func() { _ = backend.Close() })
		return backend
	}
	runtimeBackend := open()
	f.direct = open()
	runtime, err := hub.NewPostgresRuntime(ctx, runtimeBackend, f.tenant, f.owner, "")
	requireNoError(t, err)
	independent, err := hub.NewPostgresRuntime(ctx, f.direct, f.tenant, f.owner, "")
	requireNoError(t, err)
	f.handler, f.independent = runtime.Handler(), independent.Handler()
	f.request(t, f.handler, http.MethodPost, "/projects", f.owner, "", hub.Project{ID: "demo"}, http.StatusOK, nil)
	f.request(t, f.handler, http.MethodPost, "/projects", f.owner, "", hub.Project{ID: "other"}, http.StatusOK, nil)
	f.request(t, f.handler, http.MethodPost, "/agents", f.owner, "",
		hub.AgentInput{Project: "demo", Name: "Portal sponsor", Scope: "write"}, http.StatusOK, &f.sponsor)
	f.request(t, f.handler, http.MethodPost, "/agents", f.owner, "",
		hub.AgentInput{Project: "demo", Name: "Read-only agent", Scope: "read"}, http.StatusOK, &f.reader)
	f.request(t, f.handler, http.MethodPost, postgresManagedRoute, f.sponsor.Token, f.bridge,
		managedIssueRequest(101, "bridge-disabled"), http.StatusNotFound, nil)

	keyDir := t.TempDir()
	for _, item := range []struct{ name, key string }{{"owner", f.owner}, {"agent", f.sponsor.Token}} {
		file := filepath.Join(keyDir, item.name)
		requireNoError(t, os.WriteFile(file, []byte(item.key), 0600))
		if _, err := runtime.WithManagedConsolePortal(ctx, file, f.handler); err == nil {
			t.Fatalf("startup accepted the %s bearer as bridge proof", item.name)
		}
	}
	keyFile := filepath.Join(keyDir, "bridge")
	requireNoError(t, os.WriteFile(keyFile, []byte(f.bridge), 0600))
	f.handler, err = runtime.WithManagedConsolePortal(ctx, keyFile, f.handler)
	requireNoError(t, err)
	return f
}

func managedIssueRequest(account int64, request string) map[string]any {
	return map[string]any{"project": "demo", "execution_user_id": account, "request_id": request}
}

func managedRequest(ctx context.Context, handler http.Handler, method, route, bearer, key string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(ctx, method, hub.APIPrefix+route, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if key != "" {
		req.Header.Set("X-Mantis-Console-Bridge", key)
	}
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	return res
}

func (f postgresManagedConsoleFixture) request(t *testing.T, handler http.Handler, method, route, bearer, key string,
	body any, want int, out any) {
	t.Helper()
	data, err := json.Marshal(body)
	requireNoError(t, err)
	res := managedRequest(t.Context(), handler, method, route, bearer, key, data)
	if res.Code != want {
		var fault hub.Fault
		_ = json.Unmarshal(res.Body.Bytes(), &fault)
		t.Fatalf("%s %s returned %d (%s), want %d", method, route, res.Code, fault.Code, want)
	}
	if strings.HasPrefix(route, postgresManagedRoute) && key != "" && want != http.StatusNotFound &&
		res.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("managed route %s did not suppress caching", route)
	}
	if out != nil {
		requireNoError(t, json.Unmarshal(res.Body.Bytes(), out))
	}
}

func (f postgresManagedConsoleFixture) issue(t *testing.T, account int64, request, sponsor string) storage.ManagedConsoleIssue {
	t.Helper()
	var result storage.ManagedConsoleIssue
	f.request(t, f.handler, http.MethodPost, postgresManagedRoute, sponsor, f.bridge, managedIssueRequest(account, request), http.StatusOK, &result)
	if result.Token == "" {
		t.Fatal("a fresh request did not deliver its one-time bearer")
	}
	return result
}

func (f postgresManagedConsoleFixture) requireDeniedAfterTransport(t *testing.T, token, request string) {
	t.Helper()
	_, err := f.direct.CreateRuntimeTasks(t.Context(), storage.RuntimeTaskBatch{
		TaskAccess: storage.TaskAccess{ProjectKey: storage.ProjectKey{Tenant: f.tenant, Project: "demo"}, Credential: token},
		RequestID:  request, Drafts: []storage.RuntimeTaskDraft{{Title: "This task must not commit"}},
	})
	if hub.PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("independent write transaction should reject stale authority, got %v", err)
	}
	if _, err := f.direct.ListRuntimeTasks(t.Context(), storage.ProjectKey{Tenant: f.tenant, Project: "demo"}, token, ""); hub.PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("independent snapshot transaction should reject stale authority, got %v", err)
	}
	f.request(t, f.independent, http.MethodGet, "/whoami", token, "", nil, http.StatusUnauthorized, nil)
}

func TestPostgresManagedConsole(t *testing.T) {
	f := newPostgresManagedConsoleFixture(t)
	t.Run("strict bridge proof and writer scope", func(t *testing.T) {
		input := managedIssueRequest(101, "security")
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute, f.sponsor.Token, "", input, http.StatusUnauthorized, nil)
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute, f.sponsor.Token, "invalid", input, http.StatusUnauthorized, nil)
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute, "", f.bridge, input, http.StatusUnauthorized, nil)
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute, f.owner, f.bridge, input, http.StatusForbidden, nil)
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute, f.reader.Token, f.bridge, input, http.StatusForbidden, nil)
		input["project"] = "other"
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute, f.sponsor.Token, f.bridge, input, http.StatusForbidden, nil)
		f.request(t, f.independent, http.MethodGet, "/whoami", f.bridge, "", nil, http.StatusUnauthorized, nil)
		var restricted hub.AgentCredentialStatus
		f.request(t, f.handler, http.MethodPost, "/agents/"+f.sponsor.ID+"/credentials", f.owner, "",
			hub.IssueCredentialInput{Label: "MCP only", Channel: "mcp"}, http.StatusOK, &restricted)
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute, restricted.Token, f.bridge,
			managedIssueRequest(101, "wrong-channel"), http.StatusForbidden, nil)
	})
	t.Run("concurrent first response and account ownership", func(t *testing.T) {
		data, err := json.Marshal(managedIssueRequest(101, "same-key"))
		requireNoError(t, err)
		results := make(chan *httptest.ResponseRecorder, 8)
		start := make(chan struct{})
		for range cap(results) {
			go func() {
				<-start
				results <- managedRequest(t.Context(), f.handler, http.MethodPost, postgresManagedRoute, f.sponsor.Token, f.bridge, data)
			}()
		}
		close(start)
		var first storage.ManagedConsoleIssue
		var expected storage.ManagedConsoleSession
		responsesWithToken := 0
		for range cap(results) {
			res := <-results
			if res.Code != http.StatusOK {
				t.Fatalf("concurrent issuance returned HTTP %d", res.Code)
			}
			var out storage.ManagedConsoleIssue
			requireNoError(t, json.Unmarshal(res.Body.Bytes(), &out))
			if expected.ID != "" && expected != out.Session {
				t.Fatal("same account and request ID returned different session metadata")
			}
			expected = out.Session
			if out.Token != "" {
				first = out
				responsesWithToken++
			}
		}
		if responsesWithToken != 1 || first.Session.ExpiresAt.Sub(first.Session.StartedAt) != 8*time.Hour {
			t.Fatal("expected one bearer with the eight hour session lifetime")
		}
		other := f.issue(t, 202, "same-key", f.sponsor.Token)
		if first.Session.ID == other.Session.ID || first.Session.SessionID == other.Session.SessionID {
			t.Fatal("the shared project bearer collapsed account ownership")
		}
		var receipt string
		requireNoError(t, f.sql.QueryRow(t.Context(), `SELECT convert_from(body,'UTF8') FROM mantis.command_receipts
			WHERE (tenant_id,project_id,principal_id,kind,request_id)=($1,'demo','portal-account-101','managed-console-session-issue','same-key')`,
			f.tenant).Scan(&receipt))
		if strings.Contains(receipt, first.Token) || strings.Contains(receipt, "\"token\"") {
			t.Fatal("the durable issue receipt contained a bearer")
		}
		var linked int
		requireNoError(t, f.sql.QueryRow(t.Context(), `SELECT count(*) FROM mantis.managed_console_sessions m
			JOIN mantis.session_instances i USING(tenant_id,project_id,agent_id,session_id)
			WHERE (m.tenant_id,m.project_id,m.account_id,m.agent_id,i.owner_user_id,i.registered_by)=($1,'demo',101,$2,'portal:101',$3)`,
			f.tenant, first.Session.ID, f.sponsor.ID).Scan(&linked))
		if linked != 1 {
			t.Fatal("session provenance did not bind the authenticated account and sponsor")
		}

		change := managedIssueRequest(101, "same-key")
		change["session"] = "different-group"
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute, f.sponsor.Token, f.bridge, change, http.StatusConflict, nil)
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute, first.Token, f.bridge,
			managedIssueRequest(101, "cannot-sponsor"), http.StatusForbidden, nil)
		var page struct {
			Sessions []storage.ManagedConsoleSession
		}
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute+"/list", f.sponsor.Token, f.bridge,
			map[string]any{"project": "demo", "execution_user_id": 202}, http.StatusOK, &page)
		if len(page.Sessions) != 1 || page.Sessions[0] != other.Session {
			t.Fatal("list returned another account's metadata")
		}
		f.request(t, f.independent, http.MethodPost, "/tasks/create", first.Token, "", hub.CreateTaskInput{
			Project: "demo", RequestID: "before-console-revoke", TaskDraft: hub.TaskDraft{Title: "Write with the managed console"},
		}, http.StatusOK, nil)
		revoke := map[string]any{"project": "demo", "execution_user_id": 202, "instance_id": first.Session.ID}
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute+"/revoke", f.sponsor.Token, f.bridge, revoke, http.StatusNotFound, nil)
		revoke["execution_user_id"] = 101
		for range 2 {
			var revoked storage.ManagedConsoleSession
			f.request(t, f.handler, http.MethodPost, postgresManagedRoute+"/revoke", f.sponsor.Token, f.bridge, revoke, http.StatusOK, &revoked)
			if revoked.State != "revoked" {
				t.Fatal("explicit revocation did not persist")
			}
		}
		f.requireDeniedAfterTransport(t, first.Token, "after-console-revoke")
		f.request(t, f.independent, http.MethodGet, "/whoami", other.Token, "", nil, http.StatusOK, nil)
		var replay storage.ManagedConsoleIssue
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute, f.sponsor.Token, f.bridge,
			managedIssueRequest(101, "same-key"), http.StatusOK, &replay)
		if replay.Session.ID != first.Session.ID || replay.Session.State != "revoked" || replay.Token != "" {
			t.Fatal("retry did not return current metadata without a bearer")
		}
	})
	t.Run("expiry and exact sponsor propagation", func(t *testing.T) {
		var short hub.AgentCredentialStatus
		f.request(t, f.handler, http.MethodPost, "/agents/"+f.sponsor.ID+"/credentials", f.owner, "",
			hub.IssueCredentialInput{Label: "Short sponsor", LifetimeSeconds: 300}, http.StatusOK, &short)
		ticket := f.issue(t, 303, "capped-expiry", short.Token)
		if !ticket.Session.ExpiresAt.Equal(short.Expires) {
			t.Fatal("managed session outlived its exact sponsor")
		}
		var derived hub.AgentCredentialStatus
		f.request(t, f.handler, http.MethodPost, "/agents/"+ticket.Session.ID+"/credentials", f.owner, "",
			hub.IssueCredentialInput{Label: "Derived bearer", LifetimeSeconds: 3600}, http.StatusOK, &derived)
		f.request(t, f.independent, http.MethodGet, "/whoami", derived.Token, "", nil, http.StatusOK, nil)
		_, err := f.sql.Exec(t.Context(), `UPDATE mantis.agent_tokens SET expires_at=clock_timestamp()-interval '1 second'
			WHERE (tenant_id,token_id)=($1,$2)`, f.tenant, short.TokenID)
		requireNoError(t, err)
		f.requireDeniedAfterTransport(t, ticket.Token, "after-sponsor-expiry")
		f.requireDeniedAfterTransport(t, derived.Token, "after-derived-sponsor-expiry")
		f.request(t, f.independent, http.MethodGet, "/whoami", f.sponsor.Token, "", nil, http.StatusOK, nil)

		expired := f.issue(t, 304, "stored-hard-expiry", f.sponsor.Token)
		_, err = f.sql.Exec(t.Context(), `UPDATE mantis.managed_console_sessions SET expires_at=clock_timestamp()-interval '1 second'
			WHERE (tenant_id,agent_id)=($1,$2)`, f.tenant, expired.Session.ID)
		requireNoError(t, err)
		f.requireDeniedAfterTransport(t, expired.Token, "after-stored-session-expiry")
		var page struct {
			Sessions []storage.ManagedConsoleSession
		}
		f.request(t, f.handler, http.MethodPost, postgresManagedRoute+"/list", f.sponsor.Token, f.bridge,
			map[string]any{"project": "demo", "execution_user_id": 304}, http.StatusOK, &page)
		if len(page.Sessions) != 1 || page.Sessions[0].State != "expired" {
			t.Fatal("expired metadata was lost from the account history")
		}
	})
	t.Run("grant changes and exact credential revocation", func(t *testing.T) {
		ticket := f.issue(t, 404, "grant-version", f.sponsor.Token)
		grant := "/agents/" + f.sponsor.ID + "/project-grants/demo"
		var changed storage.AgentProjectGrant
		f.request(t, f.handler, http.MethodPut, grant, f.owner, "",
			map[string]any{"scope": "read", "expected_version": 1}, http.StatusOK, &changed)
		f.requireDeniedAfterTransport(t, ticket.Token, "after-grant-change")
		f.request(t, f.handler, http.MethodPut, grant, f.owner, "",
			map[string]any{"scope": "write", "expected_version": changed.Version}, http.StatusOK, nil)
		f.requireDeniedAfterTransport(t, ticket.Token, "after-grant-restored")
		var sponsor hub.AgentCredentialStatus
		f.request(t, f.handler, http.MethodPost, "/agents/"+f.sponsor.ID+"/credentials", f.owner, "",
			hub.IssueCredentialInput{Label: "Revocable independent sponsor"}, http.StatusOK, &sponsor)
		revoked := f.issue(t, 404, "exact-revocation", sponsor.Token)
		f.request(t, f.handler, http.MethodDelete, "/agents/"+f.sponsor.ID+"/credentials/"+sponsor.TokenID, f.owner, "",
			nil, http.StatusOK, nil)
		f.requireDeniedAfterTransport(t, revoked.Token, "after-exact-sponsor-revoked")
		f.request(t, f.independent, http.MethodGet, "/whoami", f.sponsor.Token, "", nil, http.StatusOK, nil)
	})
	t.Run("revoked sponsor retires questions and worker preference", func(t *testing.T) {
		var sponsor hub.AgentCredentialStatus
		f.request(t, f.handler, http.MethodPost, "/agents/"+f.sponsor.ID+"/credentials", f.owner, "",
			hub.IssueCredentialInput{Label: "Question and worker preference sponsor"}, http.StatusOK, &sponsor)
		author := f.issue(t, 505, "question-author", sponsor.Token)
		var current, preferred hub.Task
		create := func(request string, task *hub.Task) {
			t.Helper()
			f.request(t, f.independent, http.MethodPost, "/tasks/create", f.owner, "", hub.CreateTaskInput{
				Project: "demo", RequestID: request, TaskDraft: hub.TaskDraft{Title: request},
			}, http.StatusOK, task)
		}
		create("console-question-task", &current)
		create("console-preferred-task", &preferred)
		var claim hub.Claim
		f.request(t, f.independent, http.MethodPost, "/tasks/claim", author.Token, "", hub.ClaimTaskInput{
			Project: "demo", TaskID: current.ID, RequestID: "console-question-claim",
		}, http.StatusOK, &claim)
		ref := storage.TaskQuestionAttempt{Project: "demo", TaskID: current.ID, Attempt: claim.Attempt, LeaseGeneration: claim.LeaseGeneration}
		var question storage.TaskQuestionReceipt
		f.request(t, f.independent, http.MethodPost, "/tasks/questions/ask", author.Token, "", hub.AskTaskQuestionInput{
			TaskQuestionAttempt: ref, ClaimToken: claim.Token, RecipientID: f.sponsor.ID,
			Body: "Can you verify this result?", RequestID: "managed-open-question",
		}, http.StatusOK, &question)
		_, err := f.sql.Exec(t.Context(), `UPDATE mantis.tasks SET preferred_agent_id=$3,preferred_until=clock_timestamp()+interval '5 minutes'
			WHERE (tenant_id,project_id,id)=($1,'demo',$2)`, f.tenant, preferred.ID, author.Session.ID)
		requireNoError(t, err)
		preferredClaim := hub.ClaimTaskInput{Project: "demo", TaskID: preferred.ID, RequestID: "after-managed-preference"}
		f.request(t, f.independent, http.MethodPost, "/tasks/claim", f.sponsor.Token, "",
			preferredClaim, http.StatusConflict, nil)
		inbox := hub.ListOpenTaskQuestionsInput{Project: "demo"}
		var page storage.TaskQuestionPage[storage.TaskQuestionSummary]
		f.request(t, f.independent, http.MethodPost, "/tasks/questions/open", f.sponsor.Token, "", inbox, http.StatusOK, &page)
		if len(page.Items) != 1 || page.Items[0].QuestionID != question.QuestionID {
			t.Fatal("live managed author was missing from the responder inbox")
		}
		f.request(t, f.handler, http.MethodDelete, "/agents/"+f.sponsor.ID+"/credentials/"+sponsor.TokenID, f.owner, "",
			nil, http.StatusOK, nil)
		f.request(t, f.independent, http.MethodPost, "/tasks/questions/open", f.sponsor.Token, "", inbox, http.StatusOK, &page)
		if len(page.Items) != 0 {
			t.Fatal("a sponsor-revoked author left an actionable question")
		}
		f.request(t, f.independent, http.MethodPost, "/tasks/claim", f.sponsor.Token, "",
			preferredClaim, http.StatusOK, &claim)
		if claim.ID != preferred.ID {
			t.Fatal("the revoked managed worker kept another writer from claiming the preferred task")
		}
	})
}
