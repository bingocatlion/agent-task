//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	pg "mantis.local/mantis/hub/storage/postgres"
)

func taskLinkFixtureRandom(t *testing.T) []byte {
	t.Helper()
	data := make([]byte, 32)
	_, err := rand.Read(data)
	requireNoError(t, err)
	return data
}

func taskLinkFixtureConfig(t *testing.T, dsn string) *pgx.ConnConfig {
	t.Helper()
	endpoint, err := url.Parse(dsn)
	if err != nil || endpoint.Hostname() != "127.0.0.1" || endpoint.Path != "/mantis_test_task_links" ||
		endpoint.Query().Get("sslmode") != "verify-full" {
		t.Fatal("a dedicated local PostgreSQL task links fixture with verify-full is required")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil || config.Host != "127.0.0.1" || config.Database != "mantis_test_task_links" ||
		config.TLSConfig == nil || config.TLSConfig.InsecureSkipVerify || len(config.Fallbacks) != 0 {
		t.Fatal("the effective PostgreSQL fixture must use local verified TLS with no alternate host")
	}
	return config
}

func taskLinkRuntimeSchema(t *testing.T, migration *pg.Schema, ownerDB *pgx.Conn, ownerConfig *pgx.ConnConfig) *pg.Schema {
	t.Helper()
	runtimeDSN := os.Getenv("MANTIS_POSTGRES_TASK_LINKS_RUNTIME_TEST_DSN")
	if runtimeDSN == "" {
		return migration
	}
	runtimeConfig := taskLinkFixtureConfig(t, runtimeDSN)
	if runtimeConfig.Port != ownerConfig.Port {
		t.Fatal("the task links runtime fixture must use the same local database port")
	}
	ctx := t.Context()
	var migrationRole string
	var ownsLinks bool
	err := ownerDB.QueryRow(ctx, `SELECT current_user,
		pg_get_userbyid((SELECT relowner FROM pg_class WHERE oid='mantis.task_links'::regclass))=current_user`).
		Scan(&migrationRole, &ownsLinks)
	requireNoError(t, err)
	if !ownsLinks {
		t.Fatal("the migration fixture must use the task links table owner")
	}
	runtimeDB, err := pgx.Connect(ctx, runtimeDSN)
	requireNoError(t, err)
	t.Cleanup(func() { _ = runtimeDB.Close(context.WithoutCancel(ctx)) })
	var runtimeRole string
	requireNoError(t, runtimeDB.QueryRow(ctx, "SELECT current_user").Scan(&runtimeRole))
	if runtimeRole == migrationRole {
		t.Fatal("the runtime fixture must use a distinct database role")
	}
	for _, query := range []string{
		"UPDATE mantis.task_links SET source_task_id=source_task_id WHERE false",
		"UPDATE mantis.task_links SET target_project_id=target_project_id WHERE false",
		"DELETE FROM mantis.task_links WHERE false",
	} {
		_, err := runtimeDB.Exec(ctx, query)
		var denied *pgconn.PgError
		if !errors.As(err, &denied) || denied.Code != "42501" {
			t.Fatalf("runtime role accepted an operation outside the link write contract: %s (%v)", query, err)
		}
	}
	runtime, err := pg.Open(ctx, runtimeDSN, pg.Options{})
	requireNoError(t, err)
	t.Cleanup(func() { _ = runtime.Close() })
	audit, err := runtime.Audit(ctx)
	requireNoError(t, err)
	if audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
		t.Fatalf("runtime role could not verify the current schema: %+v", audit)
	}
	return runtime
}

func TestPostgresCrossProjectTaskLinksUsePairedCredentialsAndLiveGrants(t *testing.T) {
	dsn := os.Getenv("MANTIS_POSTGRES_TASK_LINKS_TEST_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_POSTGRES_TASK_LINKS_TEST_DSN for the native Hub test")
	}
	ownerConfig := taskLinkFixtureConfig(t, dsn)
	ctx := t.Context()
	schema, err := pg.Open(ctx, dsn, pg.Options{})
	requireNoError(t, err)
	t.Cleanup(func() { _ = schema.Close() })
	_, err = schema.Migrate(ctx)
	requireNoError(t, err)
	db, err := pgx.Connect(ctx, dsn)
	requireNoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.WithoutCancel(ctx)) })
	runtimeSchema := taskLinkRuntimeSchema(t, schema, db, ownerConfig)
	tenant, ownerToken := "links_"+hex.EncodeToString(taskLinkFixtureRandom(t)), hex.EncodeToString(taskLinkFixtureRandom(t))
	runtime, err := hub.NewPostgresRuntime(ctx, runtimeSchema, tenant, ownerToken, "")
	requireNoError(t, err)
	handler := runtime.Handler()
	request := func(method, path, primary, peer string, body any, status int, out any) {
		t.Helper()
		payload, err := json.Marshal(body)
		requireNoError(t, err)
		req := httptest.NewRequestWithContext(ctx, method, hub.APIPrefix+path, bytes.NewReader(payload))
		req.Header.Set("Authorization", "Bearer "+primary)
		if peer != "" {
			req.Header.Set("X-Mantis-Peer-Authorization", "Bearer "+peer)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, rec.Code, status, rec.Body.String())
		}
		if out != nil {
			requireNoError(t, json.Unmarshal(rec.Body.Bytes(), out))
		}
	}
	post := func(path, primary, peer string, body any, status int, out any) {
		t.Helper()
		request(http.MethodPost, path, primary, peer, body, status, out)
	}
	post("/projects", ownerToken, "", hub.Project{ID: "demo"}, 200, nil)
	post("/projects", ownerToken, "", hub.Project{ID: "secondary"}, 200, nil)
	var capabilities hub.Capabilities
	request(http.MethodGet, "/capabilities", ownerToken, "", nil, 200, &capabilities)
	if !capabilities.TaskLinks {
		t.Fatal("native PostgreSQL cross-project links were not advertised")
	}
	issueAgent := func(project, name, scope string) hub.IssuedAgent {
		t.Helper()
		var agent hub.IssuedAgent
		post("/agents", ownerToken, "", hub.AgentInput{Project: project, Name: name, Scope: scope}, 200, &agent)
		return agent
	}
	createTask := func(project, id string) storage.TaskLinkRef {
		t.Helper()
		var task hub.Task
		post("/tasks/create", ownerToken, "", hub.CreateTaskInput{
			Project: project, RequestID: id, TaskDraft: hub.TaskDraft{Title: id},
		}, 200, &task)
		return storage.TaskLinkRef{Project: task.Project, TaskID: task.ID}
	}
	worker := issueAgent("demo", "Paired task link writer", "write")
	unpaired := issueAgent("secondary", "Different Hub principal", "read")
	anchor := createTask("demo", "source-task")
	target := createTask("secondary", "target-task")
	hidden := createTask("secondary", "hidden-task")
	grantRoute := "/agents/" + worker.ID + "/project-grants/secondary"
	request(http.MethodPut, grantRoute, ownerToken, "", map[string]any{"scope": "read", "expected_version": 0}, 200, nil)
	issuePeer := func(label string, permissions []storage.CredentialPermission) hub.AgentCredentialStatus {
		t.Helper()
		var credential hub.AgentCredentialStatus
		params := map[string]any{"project": "secondary", "label": label, "channel": "both"}
		if permissions != nil {
			params["permissions"] = permissions
		}
		post("/agents/"+worker.ID+"/credentials", ownerToken, "", params, 200, &credential)
		return credential
	}
	reader := issuePeer("Project read access", nil)
	exact := issuePeer("Read the selected target only", []storage.CredentialPermission{{
		Resource: "task", ResourceID: target.TaskID, Action: storage.CredentialTaskRead, Channel: "both",
	}})
	link := hub.CreateTaskLinkInput{TaskLinkEndpoints: storage.TaskLinkEndpoints{Source: anchor, Target: target},
		Relation: storage.RelatedTaskLink, RequestID: "link-task"}
	post("/tasks/links/create", worker.Token, "", link, 403, nil)
	post("/tasks/links/create", worker.Token, unpaired.Token, link, 403, nil)
	reversed := link
	reversed.Source, reversed.Target, reversed.RequestID = target, anchor, "reverse-link"
	post("/tasks/links/create", reader.Token, worker.Token, reversed, 403, nil)

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client := mcp.NewClient(&mcp.Implementation{Name: "task-link-fixture", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: server.URL + "/mcp", DisableStandaloneSSE: true,
		HTTPClient: &http.Client{Transport: taskLinkPairTransport{primary: worker.Token, peer: exact.Token}},
	}, nil)
	requireNoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	created, err := call[storage.TaskLinkReceipt](ctx, session, "create_task_link", link)
	requireNoError(t, err)
	var replay storage.TaskLinkReceipt
	post("/tasks/links/create", worker.Token, reader.Token, link, 200, &replay)
	if replay != created || created.LinkID == "" || created.Revision != 1 {
		t.Fatalf("REST did not recover the original MCP link: %+v %+v", created, replay)
	}
	post("/tasks/links/create", ownerToken, "", reversed, 200, &replay)
	if replay != created {
		t.Fatalf("reverse creation duplicated the active relationship: %+v", replay)
	}
	hiddenLink := link
	hiddenLink.Target = hidden
	post("/tasks/links/create", worker.Token, reader.Token, hiddenLink, 409, nil)
	hiddenLink.RequestID = "hidden-link"
	post("/tasks/links/create", worker.Token, exact.Token, hiddenLink, 403, nil)
	post("/tasks/links/create", worker.Token, reader.Token, hiddenLink, 200, nil)

	detail := func(task storage.TaskLinkRef) string {
		return "/projects/" + task.Project + "/tasks/" + task.TaskID + "/links/" + created.LinkID
	}
	for _, direction := range []struct {
		task       storage.TaskLinkRef
		main, peer string
	}{{anchor, worker.Token, exact.Token}, {target, reader.Token, worker.Token}} {
		var stored storage.TaskLink
		request(http.MethodGet, detail(direction.task), direction.main, direction.peer, nil, 200, &stored)
		if stored.TaskLinkReceipt != created || stored.TaskLinkEndpoints != link.TaskLinkEndpoints || stored.CreatedBy != worker.ID {
			t.Fatalf("deep link returned invalid task coordinates: %+v", stored)
		}
	}
	request(http.MethodGet, "/projects/secondary/tasks/"+target.TaskID, worker.Token, exact.Token, nil, 403, nil)
	request(http.MethodGet, "/projects/secondary/tasks/"+target.TaskID, reader.Token, "", nil, 200, nil)
	query := hub.ListTaskLinksInput{Anchor: anchor, TaskLinkPageInput: hub.TaskLinkPageInput{Limit: 1}}
	var exactPage storage.TaskLinkPage
	post("/tasks/links/list", worker.Token, exact.Token, query, 200, &exactPage)
	if len(exactPage.Items) != 1 || exactPage.Items[0].LinkID != created.LinkID || exactPage.NextCursor != "" {
		t.Fatalf("a hidden link affected exact-task pagination: %+v", exactPage)
	}
	var firstPage storage.TaskLinkPage
	post("/tasks/links/list", worker.Token, reader.Token, query, 200, &firstPage)
	if len(firstPage.Items) != 1 || firstPage.NextCursor == "" {
		t.Fatalf("expected a continuation with two visible links: %+v", firstPage)
	}
	query.After = firstPage.NextCursor
	var secondPage storage.TaskLinkPage
	post("/tasks/links/list", worker.Token, reader.Token, query, 200, &secondPage)
	if len(secondPage.Items) != 1 || secondPage.NextCursor != "" ||
		secondPage.Items[0].LinkID == firstPage.Items[0].LinkID {
		t.Fatalf("bad second authorized page: %+v", secondPage)
	}

	var events hub.EventPage
	request(http.MethodGet, "/projects/demo/events", worker.Token, "", nil, 200, &events)
	for _, event := range events.Items {
		if event.Kind == storage.CreateTaskLinkCommand || event.Kind == storage.DeleteTaskLinkCommand {
			t.Fatal("cross-project link leaked into the unpaired project's general event stream")
		}
	}
	activity := hub.TaskLinkActivityInput{Project: "demo", TaskLinkPageInput: hub.TaskLinkPageInput{Limit: 1}}
	var visibleActivity storage.TaskLinkPage
	post("/projects/task-link-activity", worker.Token, exact.Token, activity, 200, &visibleActivity)
	if len(visibleActivity.Items) != 1 || visibleActivity.Items[0].LinkID != created.LinkID || visibleActivity.NextCursor != "" {
		t.Fatalf("activity returned unauthorized target visibility: %+v", visibleActivity)
	}
	expired := issuePeer("Expiring peer credential", nil)
	expiry, err := db.Exec(ctx, `UPDATE mantis.agent_tokens SET expires_at=clock_timestamp()-INTERVAL '1 second'
		WHERE (tenant_id,agent_id,token_id)=($1,$2,$3)`, tenant, worker.ID, expired.TokenID)
	requireNoError(t, err)
	if expiry.RowsAffected() != 1 {
		t.Fatal("expected one peer credential to expire")
	}
	post("/tasks/links/create", worker.Token, expired.Token, link, 403, nil)
	request(http.MethodGet, detail(anchor), worker.Token, expired.Token, nil, 404, nil)
	request(http.MethodDelete, grantRoute, ownerToken, "", map[string]any{"expected_version": 1}, 200, nil)
	post("/tasks/links/create", worker.Token, exact.Token, link, 403, nil)
	request(http.MethodGet, detail(anchor), worker.Token, exact.Token, nil, 404, nil)
	var revokedActivity storage.TaskLinkPage
	post("/projects/task-link-activity", worker.Token, exact.Token, activity, 200, &revokedActivity)
	if len(revokedActivity.Items) != 0 || revokedActivity.NextCursor != "" {
		t.Fatalf("revocation disclosed activity or pagination: %+v", revokedActivity)
	}
	stalePage, err := call[storage.TaskLinkPage](ctx, session, "list_task_links", hub.ListTaskLinksInput{Anchor: anchor})
	requireNoError(t, err)
	if len(stalePage.Items) != 0 {
		t.Fatalf("cached MCP session kept a revoked link: %+v", stalePage)
	}

	deleteLink := hub.DeleteTaskLinkInput{TaskLinkEndpoints: link.TaskLinkEndpoints, LinkID: created.LinkID,
		ExpectedRevision: created.Revision, RequestID: "delete-task-link"}
	post("/tasks/links/delete", worker.Token, reader.Token, deleteLink, 403, nil)
	request(http.MethodPut, grantRoute, ownerToken, "", map[string]any{"scope": "read", "expected_version": 2}, 200, nil)
	request(http.MethodGet, detail(anchor), worker.Token, reader.Token, nil, 404, nil)
	restored := issuePeer("Fresh secondary grant credential", nil)
	post("/tasks/links/create", worker.Token, restored.Token, link, 200, &replay)
	if replay != created {
		t.Fatalf("restored access did not recover the original receipt: %+v", replay)
	}
	wrong := deleteLink
	wrong.ExpectedRevision++
	post("/tasks/links/delete", ownerToken, "", wrong, 409, nil)
	var deleted storage.TaskLinkReceipt
	post("/tasks/links/delete", ownerToken, "", deleteLink, 200, &deleted)
	post("/tasks/links/delete", ownerToken, "", deleteLink, 200, &replay)
	if deleted != replay || deleted.Revision != 2 || deleted.LinkID != created.LinkID {
		t.Fatalf("unexpected deletion replay: %+v %+v", deleted, replay)
	}
	request(http.MethodGet, detail(anchor), ownerToken, "", nil, 404, nil)
	request(http.MethodGet, detail(target), ownerToken, "", nil, 404, nil)
}
