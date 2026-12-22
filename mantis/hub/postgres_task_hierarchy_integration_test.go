//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package hub_test

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	pg "mantis.local/mantis/hub/storage/postgres"
)

type postgresTaskHierarchyFixture struct {
	server       http.Handler
	owner, token string
}

func hierarchyFixtureConfig(t *testing.T, dsn string) *pgx.ConnConfig {
	t.Helper()
	endpoint, err := url.Parse(dsn)
	if err != nil || endpoint.Hostname() != "127.0.0.1" || endpoint.Path != "/mantis_test_task_hierarchy" ||
		endpoint.Query().Get("sslmode") != "verify-full" {
		t.Fatal("a dedicated local PostgreSQL hierarchy fixture with verify-full is required")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil || config.Host != "127.0.0.1" || config.Database != "mantis_test_task_hierarchy" ||
		config.TLSConfig == nil || config.TLSConfig.InsecureSkipVerify || len(config.Fallbacks) != 0 {
		t.Fatal("the effective PostgreSQL hierarchy fixture must use local verified TLS with no alternate host")
	}
	return config
}

func newPostgresTaskHierarchyFixture(t *testing.T) postgresTaskHierarchyFixture {
	t.Helper()
	dsn := os.Getenv("MANTIS_POSTGRES_TASK_HIERARCHY_TEST_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_POSTGRES_TASK_HIERARCHY_TEST_DSN to a dedicated PostgreSQL fixture")
	}
	migration := hierarchyFixtureConfig(t, dsn)
	ctx := t.Context()
	schema, err := pg.Open(ctx, dsn, pg.Options{})
	requireNoError(t, err)
	t.Cleanup(func() { _ = schema.Close() })
	_, err = schema.Migrate(ctx)
	requireNoError(t, err)
	runtimeSchema := schema
	if runtimeDSN := os.Getenv("MANTIS_POSTGRES_TASK_HIERARCHY_RUNTIME_DSN"); runtimeDSN != "" {
		config := hierarchyFixtureConfig(t, runtimeDSN)
		if config.Port != migration.Port || config.User == migration.User {
			t.Fatal("use the same local database with a distinct runtime role")
		}
		runtimeSchema, err = pg.Open(ctx, runtimeDSN, pg.Options{})
		requireNoError(t, err)
		t.Cleanup(func() { _ = runtimeSchema.Close() })
	}
	owner := "task-hierarchy-fixture-" + rand.Text()
	runtime, err := hub.NewPostgresRuntime(ctx, runtimeSchema, "hierarchy-"+rand.Text(), owner, "")
	requireNoError(t, err)
	f := postgresTaskHierarchyFixture{server: runtime.Handler(), owner: owner}
	f.request(t, http.MethodPost, "/projects", owner, hub.Project{ID: "demo"}, http.StatusOK, nil)
	var agent hub.IssuedAgent
	f.request(t, http.MethodPost, "/agents", owner, hub.AgentInput{Project: "demo", Name: "Hierarchy worker", Scope: "write"},
		http.StatusOK, &agent)
	f.token = agent.Token
	return f
}

func (f postgresTaskHierarchyFixture) request(t *testing.T, method, route, bearer string, input any, status int, result any) {
	t.Helper()
	body, err := json.Marshal(input)
	requireNoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), method, hub.APIPrefix+route, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+bearer)
	res := httptest.NewRecorder()
	f.server.ServeHTTP(res, req)
	if res.Code != status {
		t.Fatalf("%s %s returned %d, want %d: %s", method, route, res.Code, status, res.Body.String())
	}
	if result != nil {
		requireNoError(t, json.Unmarshal(res.Body.Bytes(), result))
	}
}

func TestPostgresTaskHierarchyMCPAndREST(t *testing.T) {
	f := newPostgresTaskHierarchyFixture(t)
	ctx := t.Context()
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	worker := connect(t, server.URL, f.token)
	var capabilities hub.Capabilities
	f.request(t, http.MethodGet, "/capabilities", f.token, nil, http.StatusOK, &capabilities)
	if !capabilities.TaskHierarchy {
		t.Fatal("the audited PostgreSQL Hub did not advertise task hierarchy")
	}

	in := hub.CreateTasksInput{Project: "demo", RequestID: "native-hierarchy", Tasks: []hub.BatchTaskDraft{
		{Ref: "first", ParentRef: "parent", TaskDraft: hub.TaskDraft{Title: "First child"}},
		{Ref: "second", ParentRef: "parent", TaskDraft: hub.TaskDraft{Title: "Second child"}, DependsOnRefs: []string{"prerequisite"}},
		{Ref: "parent", TaskDraft: hub.TaskDraft{Title: "Parent task"}},
		{Ref: "prerequisite", TaskDraft: hub.TaskDraft{Title: "Independent prerequisite"}},
	}}
	batch := exercise[hub.CreateTasksResult](t, worker, "create_tasks", in)
	if len(batch.Tasks) != len(in.Tasks) {
		t.Fatalf("expected all task references, got %d", len(batch.Tasks))
	}
	first, second, parent := batch.Tasks[0].Task, batch.Tasks[1].Task, batch.Tasks[2].Task
	if first.ParentTaskID != parent.ID || second.ParentTaskID != parent.ID || len(parent.Dependencies) != 0 {
		t.Fatal("native parents were not created separately from dependencies")
	}
	if _, err := call[*hub.Claim](ctx, worker, "claim_task", hub.ClaimTaskInput{
		Project: "demo", TaskID: second.ID, RequestID: "child-dependency-fence",
	}); hub.PublicFault(err).Code != "DEPS_UNMET" {
		t.Fatalf("hierarchy changed prerequisite admission: %v", err)
	}

	var attached hub.Task
	f.request(t, http.MethodPost, "/tasks/create", f.token, hub.CreateTaskInput{Project: "demo", RequestID: "attach-existing-parent",
		TaskDraft: hub.TaskDraft{Title: "New child", ParentTaskID: parent.ID}}, http.StatusOK, &attached)
	if attached.ParentTaskID != parent.ID {
		t.Fatal("REST creation lost the existing parent")
	}
	readParent := func(expected hub.TaskChildSummary) {
		t.Helper()
		var detail hub.TaskDetail
		f.request(t, http.MethodGet, "/projects/demo/tasks/"+parent.ID, f.token, nil, http.StatusOK, &detail)
		if detail.Status != "todo" || detail.ChildSummary == nil || *detail.ChildSummary != expected {
			t.Fatalf("unexpected lifecycle/rollup: %q, %+v", detail.Status, detail.ChildSummary)
		}
	}
	readParent(hub.TaskChildSummary{Status: "todo", Total: 3, Todo: 3})
	claim := exercise[*hub.Claim](t, worker, "claim_task", hub.ClaimTaskInput{Project: "demo", TaskID: first.ID, RequestID: "claim-first-child"})
	if claim == nil {
		t.Fatal("child was not claimable")
	}
	readParent(hub.TaskChildSummary{Status: "doing", Total: 3, Todo: 2, Doing: 1})
	lease := hub.LeaseInput{Project: "demo", TaskID: first.ID, ClaimToken: claim.Token, LeaseGeneration: claim.LeaseGeneration}
	exercise[hub.HandoffResult](t, worker, "handoff", hub.HandoffInput{
		LeaseInput: lease, ToStatus: "review", Note: "Child is ready for review.", RequestID: "submit-first-child",
	})
	readParent(hub.TaskChildSummary{Status: "todo", Total: 3, Todo: 2, Review: 1})

	legacyChild := exercise[hub.TaskDetail](t, worker, "get_task", map[string]string{"project": "demo", "task_id": batch.Tasks[3].Task.ID})
	if legacyChild.ParentTaskID != "" || legacyChild.ChildSummary != nil {
		t.Fatal("an unrelated task acquired hierarchy metadata")
	}
	var snapshot hub.ProjectSnapshot
	f.request(t, http.MethodGet, "/projects/demo/snapshot", f.token, nil, http.StatusOK, &snapshot)
	list := exercise[[]hub.Task](t, worker, "list_tasks", map[string]string{"project": "demo"})
	for _, tasks := range [][]hub.Task{snapshot.Tasks, list} {
		var found bool
		for _, task := range tasks {
			if task.ID == parent.ID && task.ChildSummary != nil && task.ChildSummary.Review == 1 {
				found = true
			}
		}
		if !found {
			t.Fatal("list or board snapshot lacked the live parent summary")
		}
	}

	replay := exercise[hub.CreateTasksResult](t, worker, "create_tasks", in)
	if !reflect.DeepEqual(batch, replay) {
		t.Fatal("retry changed the original batch receipt")
	}
	changed := in
	changed.Tasks = append([]hub.BatchTaskDraft(nil), in.Tasks...)
	changed.Tasks[0].ParentRef = "prerequisite"
	if _, err := call[hub.CreateTasksResult](ctx, worker, "create_tasks", changed); hub.PublicFault(err).Code != "CONFLICT" {
		t.Fatalf("request ID accepted changed hierarchy: %v", err)
	}

	parentClaim := exercise[*hub.Claim](t, worker, "claim_task", hub.ClaimTaskInput{Project: "demo", TaskID: parent.ID, RequestID: "claim-parent-task"})
	if parentClaim == nil || parentClaim.ID != parent.ID {
		t.Fatal("native child edges became implicit prerequisites")
	}
}

func TestPostgresTaskHierarchyRejectsInvalidEdgesAndProtectsRestrictedReads(t *testing.T) {
	f := newPostgresTaskHierarchyFixture(t)
	f.request(t, http.MethodPost, "/projects", f.owner, hub.Project{ID: "other"}, http.StatusOK, nil)
	var external hub.Task
	f.request(t, http.MethodPost, "/tasks/create", f.owner, hub.CreateTaskInput{
		Project: "other", RequestID: "other-project-parent",
		TaskDraft: hub.TaskDraft{Title: "Another project's task"}}, http.StatusOK, &external)
	var before hub.ProjectSnapshot
	f.request(t, http.MethodGet, "/projects/demo/snapshot", f.token, nil, http.StatusOK, &before)
	for _, trial := range []struct {
		name   string
		drafts []hub.BatchTaskDraft
		status int
	}{
		{"self", []hub.BatchTaskDraft{{Ref: "one", ParentRef: "one", TaskDraft: hub.TaskDraft{Title: "One"}}}, http.StatusBadRequest},
		{"cycle", []hub.BatchTaskDraft{
			{Ref: "one", ParentRef: "two", TaskDraft: hub.TaskDraft{Title: "One"}},
			{Ref: "two", ParentRef: "one", TaskDraft: hub.TaskDraft{Title: "Two"}},
		}, http.StatusBadRequest},
		{"unknown-ref", []hub.BatchTaskDraft{{Ref: "one", ParentRef: "missing", TaskDraft: hub.TaskDraft{Title: "One"}}}, http.StatusBadRequest},
		{"both-parents", []hub.BatchTaskDraft{
			{Ref: "one", ParentRef: "two", TaskDraft: hub.TaskDraft{Title: "One", ParentTaskID: external.ID}},
			{Ref: "two", TaskDraft: hub.TaskDraft{Title: "Two"}},
		}, http.StatusBadRequest},
		{"unknown-parent", []hub.BatchTaskDraft{
			{Ref: "prior", TaskDraft: hub.TaskDraft{Title: "Must roll back"}},
			{Ref: "child", TaskDraft: hub.TaskDraft{Title: "One", ParentTaskID: "unknown-task"}},
		}, http.StatusNotFound},
		{"cross-project-parent", []hub.BatchTaskDraft{
			{Ref: "prior", TaskDraft: hub.TaskDraft{Title: "Must roll back"}},
			{Ref: "child", TaskDraft: hub.TaskDraft{Title: "One", ParentTaskID: external.ID}},
		}, http.StatusNotFound},
	} {
		t.Run(trial.name, func(t *testing.T) {
			f.request(t, http.MethodPost, "/tasks/create-batch", f.token,
				hub.CreateTasksInput{Project: "demo", RequestID: trial.name, Tasks: trial.drafts}, trial.status, nil)
		})
	}
	var after hub.ProjectSnapshot
	f.request(t, http.MethodGet, "/projects/demo/snapshot", f.token, nil, http.StatusOK, &after)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("rejected batch added tasks or project events")
	}

	var batch hub.CreateTasksResult
	f.request(t, http.MethodPost, "/tasks/create-batch", f.token, hub.CreateTasksInput{
		Project: "demo", RequestID: "unknown-parent", Tasks: []hub.BatchTaskDraft{
			{Ref: "root", TaskDraft: hub.TaskDraft{Title: "Parent"}},
			{Ref: "child", ParentRef: "root", TaskDraft: hub.TaskDraft{Title: "Restricted child"}},
			{Ref: "other", ParentRef: "root", TaskDraft: hub.TaskDraft{Title: "Another child"}},
		},
	}, http.StatusOK, &batch)
	parent, child := batch.Tasks[0].Task, batch.Tasks[1].Task
	var agent hub.IssuedAgent
	f.request(t, http.MethodPost, "/agents", f.owner,
		hub.AgentInput{Project: "demo", Name: "Scoped task reader", Scope: "read"}, http.StatusOK, &agent)
	var scoped hub.AgentCredentialStatus
	f.request(t, http.MethodPost, "/agents/"+agent.ID+"/credentials", f.owner, hub.IssueCredentialInput{
		Project: "demo", Label: "Only exact tasks", Channel: "both", Permissions: []storage.CredentialPermission{
			{Resource: "task", ResourceID: parent.ID, Action: "read", Channel: "both"},
			{Resource: "task", ResourceID: child.ID, Action: "read", Channel: "both"},
		}}, http.StatusOK, &scoped)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	restricted := connect(t, server.URL, scoped.Token)
	for _, exact := range []hub.Task{parent, child} {
		var rest hub.TaskDetail
		f.request(t, http.MethodGet, "/projects/demo/tasks/"+exact.ID, scoped.Token, nil, http.StatusOK, &rest)
		mcp := exercise[hub.TaskDetail](t, restricted, "get_task", map[string]string{"project": "demo", "task_id": exact.ID})
		for _, view := range []hub.TaskDetail{rest, mcp} {
			if view.ID != exact.ID || view.ParentTaskID != "" || view.ChildSummary != nil {
				t.Fatal("an exact-task token saw hierarchy metadata")
			}
		}
	}
}
