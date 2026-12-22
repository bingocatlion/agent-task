// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"
)

func TestSQLiteExecutionInboxRoutesRespectReaderAndWriter(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(ctx, path); err != nil {
		t.Fatal(err)
	}
	store, err := repo.OpenSQLite(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testRelationalExecutionInboxRoutes(t, store, "sqlite-inbox-project")
}

func TestPostgresExecutionInboxRoutesRespectReaderAndWriter(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_FAILURE_ACK_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_FAILURE_ACK_DSN to a migrated PostgreSQL fixture")
	}
	target, err := url.Parse(dsn)
	if err != nil || target.Hostname() != "127.0.0.1" || !strings.HasPrefix(target.Path, "/mantis_test_") ||
		target.Query().Get("sslmode") != "verify-full" {
		t.Fatal("PostgreSQL inbox fixture requires a loopback mantis_test_* database with verified TLS")
	}
	store, err := repo.OpenPostgresExecution(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testRelationalExecutionInboxRoutes(t, store, "postgres-inbox-project")
}

func testRelationalExecutionInboxRoutes(t *testing.T, store *repo.Store, project string) {
	t.Helper()
	const secret = "inbox-fixture-signing"
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", secret)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	account := func(login string) domain.User {
		t.Helper()
		user, err := store.RefreshIdentity(domain.User{LoginName: login})
		must(err)
		return user
	}
	owner, viewer, outsider := account("inbox-owner"), account("inbox-viewer"), account("inbox-outsider")
	must(store.PutProject(domain.Project{ID: project, Name: "Desktop inbox fixture", OwnerID: owner.ID,
		Members: []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}))
	exec := domain.TelemetryContext{ProjectID: project}
	must(store.PutRun(domain.Run{ID: "run-approval", Status: "waiting", ExecutionContext: exec,
		Nodes: map[string]*domain.NodeRun{"gate": {NodeID: "gate", Status: "waiting_approval", Attempt: 2, ReworkCount: 1}}}))
	must(store.PutRun(domain.Run{ID: "run-failure", Status: "failed", ExecutionContext: exec,
		Nodes: map[string]*domain.NodeRun{"compile": {NodeID: "compile", Status: "failed", Attempt: 3, Error: "fixture secret"}}}))

	service := engine.New(store, runtime.NewManager(t.TempDir()))
	service.ConfigureExecution(project, project, 30*time.Second, false)
	router := New(store, service, nil, "", "")
	request := func(user domain.User, method, url, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, url, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if user.ID > 0 {
			value, err := auth.SignUser(&auth.User{ID: user.ID, LoginName: user.LoginName, AuthTime: time.Now()}, secret)
			must(err)
			req.AddCookie(&http.Cookie{Name: authCookieName, Value: value})
		}
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		if response.Code != want || strings.Contains(response.Body.String(), "fixture secret") && strings.Contains(url, "action-inbox") {
			t.Fatalf("%s %s responded %d, want %d: %s", method, url, response.Code, want, response.Body)
		}
		return response
	}
	source := "/api/runs/action-inbox?projectId=" + project
	list := func(user domain.User, query string) []runstore.RunActionInboxItem {
		t.Helper()
		reply := request(user, http.MethodGet, source+query, "", http.StatusOK)
		var body struct {
			Items       []runstore.RunActionInboxItem `json:"items"`
			CountStatus string                        `json:"countStatus"`
		}
		must(json.Unmarshal(reply.Body.Bytes(), &body))
		if body.CountStatus != "unavailable" {
			t.Fatalf("bounded source claimed exact counts: %s", reply.Body)
		}
		return body.Items
	}
	request(outsider, http.MethodGet, source, "", http.StatusForbidden)
	request(domain.User{}, http.MethodGet, source, "", http.StatusUnauthorized)
	read := list(viewer, "")
	if len(read) != 1 || read[0].RunID != "run-failure" || !slices.Equal(read[0].AllowedActions, []string{"open"}) {
		t.Fatalf("viewer source rights: %+v", read)
	}
	request(viewer, http.MethodGet, "/api/runs/run-failure", "", http.StatusOK)
	writable := list(owner, "&kind=failed_run")
	if len(writable) != 1 || writable[0].FailureID == "" || !slices.Contains(writable[0].AllowedActions, "acknowledge_failure") {
		t.Fatalf("writer failed attempt scope: %+v", writable)
	}
	failure := writable[0]
	ack := runstore.RunFailureAcknowledgement{ProjectID: project, FailureID: failure.FailureID, NodeID: failure.NodeID,
		Expected: failure.Expected, RunRevision: &failure.RunRevision, ExecutionGeneration: &failure.ExecutionGeneration}
	body, err := json.Marshal(ack)
	must(err)
	const acknowledge = "/api/runs/run-failure/acknowledge-failure"
	request(viewer, http.MethodPost, acknowledge, string(body), http.StatusForbidden)
	stale := ack
	wrong := *ack.Expected
	wrong.Attempt--
	stale.Expected = &wrong
	staleBody, err := json.Marshal(stale)
	must(err)
	request(owner, http.MethodPost, acknowledge, string(staleBody), http.StatusConflict)
	first := request(owner, http.MethodPost, acknowledge, string(body), http.StatusOK)
	replay := request(owner, http.MethodPost, acknowledge, string(body), http.StatusOK)
	if first.Body.String() != replay.Body.String() || strings.Contains(replay.Body.String(), "actor") {
		t.Fatalf("receipt replay changed or exposed actor metadata: %s %s", first.Body, replay.Body)
	}
	if failures := list(viewer, "&kind=failed_run"); len(failures) != 0 {
		t.Fatalf("acknowledged failure remains visible to a viewer: %+v", failures)
	}
	detail := request(viewer, http.MethodGet, "/api/runs/run-failure", "", http.StatusOK)
	if !strings.Contains(detail.Body.String(), `"status":"failed"`) {
		t.Fatalf("acknowledgement changed the original Run: %s", detail.Body)
	}
	review := list(owner, "&kind=execution_approval")
	if len(review) != 1 || review[0].NodeID != "gate" || review[0].Expected == nil || review[0].Expected.Attempt != 2 ||
		review[0].Expected.ReworkCount != 1 || !slices.Equal(review[0].AllowedActions, []string{"open", "approve"}) {
		t.Fatalf("writer exact gate: %+v", review)
	}
	decision, err := json.Marshal(domain.HumanDecision{NodeID: review[0].NodeID, Expected: review[0].Expected})
	must(err)
	const decide = "/api/runs/run-approval/approve"
	request(viewer, http.MethodPost, decide, string(decision), http.StatusForbidden)
	request(owner, http.MethodPost, decide,
		`{"nodeId":"gate","expected":{"status":"waiting_approval","attempt":1,"reworkCount":1}}`, http.StatusConflict)
	request(owner, http.MethodPost, decide, string(decision), http.StatusOK)
	if pending := list(owner, "&kind=execution_approval"); len(pending) != 0 {
		t.Fatalf("the original decision left a ghost approval: %+v", pending)
	}
}
