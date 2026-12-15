// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gin-gonic/gin"
)

func TestScyllaExecutionRunHTTPReadScopeAndRevocation(t *testing.T) {
	f := newScyllaRunReadFixture(t)
	router := f.router(f.reader, nil)
	admin := registerScyllaRunActor(t, router, "scylla-run-admin")
	owner := registerScyllaRunActor(t, router, "scylla-run-owner")
	viewer := registerScyllaRunActor(t, router, "scylla-run-viewer")
	outsider := registerScyllaRunActor(t, router, "scylla-run-outsider")
	project := writeScyllaRunProject(t, router, owner, domain.Project{
		ID: "scylla-run-team", Name: "Run team", Members: []domain.ProjectMember{{UserID: viewer.id, Role: domain.ProjectRoleViewer}},
	})
	foreign := writeScyllaRunProject(t, router, owner, domain.Project{ID: "scylla-run-foreign", Name: "Other team"})
	original := f.create(t, project.ID, "first-visible-run", owner.id, "queued")
	mine := f.create(t, project.ID, "second-visible-run", viewer.id, "running")
	hidden := f.create(t, foreign.ID, "foreign-run", owner.id, "running")

	scyllaRunHTTP(t, router, http.MethodGet, "/api/runs", nil, nil, http.StatusUnauthorized)
	scyllaRunHTTP(t, router, http.MethodGet, "/api/projects/"+project.ID, nil, viewer.bearer, http.StatusOK)
	scyllaRunHTTP(t, router, http.MethodGet, "/api/projects/"+foreign.ID, nil, viewer.bearer, http.StatusForbidden)
	assertScyllaRunList(t, router, "", viewer.bearer, mine.ID, original.ID)
	assertScyllaRunList(t, router, "?responsible=me", viewer.bearer, mine.ID)
	assertScyllaRunList(t, router, "?projectId="+project.ID, viewer.bearer, mine.ID, original.ID)
	assertScyllaRunList(t, router, "", outsider.bearer)
	assertScyllaRunList(t, router, "", admin.bearer, hidden.ID, mine.ID, original.ID)
	scyllaRunHTTP(t, router, http.MethodGet, "/api/runs?projectId="+foreign.ID, nil, viewer.bearer, http.StatusForbidden)
	detail := func(id string) string { return "/api/runs/" + id }
	wait := func(id string) string { return "/api/runs/" + id + "/wait?timeoutSec=0" }
	detailResponse := scyllaRunHTTP(t, router, http.MethodGet, detail(original.ID), nil, viewer.bearer, http.StatusOK)
	var run domain.Run
	if json.Unmarshal(detailResponse.Body.Bytes(), &run) != nil || run.ID != original.ID ||
		run.WorkflowSnapshot.ID != original.WorkflowID || run.Nodes["gate"] == nil || run.Nodes["gate"].Output != "private-node-detail" {
		t.Fatal("real detail handler did not return the authorized ScyllaDB run graph")
	}
	scyllaRunHTTP(t, router, http.MethodGet, detail(original.ID), nil, outsider.bearer, http.StatusForbidden)
	scyllaRunHTTP(t, router, http.MethodGet, detail(hidden.ID), nil, viewer.bearer, http.StatusForbidden)
	response := scyllaRunHTTP(t, router, http.MethodGet, wait(original.ID), nil, viewer.bearer, http.StatusOK)
	var result runWaitResult
	if json.Unmarshal(response.Body.Bytes(), &result) != nil || result.RunID != original.ID ||
		result.ProjectID != project.ID || result.Status != "queued" || !result.TimedOut {
		t.Fatalf("wait handler did not return the authoritative header and current state: %s", response.Body.String())
	}
	scyllaRunHTTP(t, router, http.MethodGet, wait(mine.ID), nil, viewer.bearer, http.StatusOK)
	scyllaRunHTTP(t, router, http.MethodGet, wait(hidden.ID), nil, viewer.bearer, http.StatusForbidden)
	scyllaRunHTTP(t, router, http.MethodGet, wait(original.ID), nil, outsider.bearer, http.StatusForbidden)

	// True loss of the old generation must remain invisible even if an
	// already-staged project index candidate still names it.
	cancelled, err := f.writer.CancelQueuedRun(original.ID)
	if err != nil || !cancelled {
		t.Fatalf("could not void the original run before deletion: %t, %v", cancelled, err)
	}
	if err := f.writer.DeleteRun(original.ID); err != nil {
		t.Fatal(err)
	}
	scyllaRunHTTP(t, router, http.MethodGet, wait(original.ID), nil, viewer.bearer, http.StatusNotFound)
	scyllaRunHTTP(t, router, http.MethodGet, wait(original.ID), nil, admin.bearer, http.StatusNotFound)
	scyllaRunHTTP(t, router, http.MethodGet, detail(original.ID), nil, viewer.bearer, http.StatusNotFound)
	scyllaRunHTTP(t, router, http.MethodGet, detail(original.ID), nil, admin.bearer, http.StatusNotFound)
	scyllaRunHTTP(t, router, http.MethodGet, wait("unknown-old-format-run"), nil, viewer.bearer, http.StatusNotFound)
	assertScyllaRunList(t, router, "", viewer.bearer, mine.ID)
	replacement := f.create(t, project.ID, "new-id-after-deletion", owner.id, "running")
	if replacement.ID == original.ID {
		t.Fatal("a different dispatch reused a deleted run ID")
	}
	assertScyllaRunList(t, router, "", viewer.bearer, replacement.ID, mine.ID)
	scyllaRunHTTP(t, router, http.MethodGet, wait(replacement.ID), nil, viewer.bearer, http.StatusOK)

	demote := map[string]any{"id": project.ID, "name": project.Name, "membersVersion": project.MembersVersion,
		"members": []domain.ProjectMember{}}
	scyllaRunHTTP(t, router, http.MethodPut, "/api/projects", demote, owner.bearer, http.StatusOK)
	scyllaRunHTTP(t, router, http.MethodGet, "/api/projects/"+project.ID, nil, viewer.bearer, http.StatusForbidden)
	assertScyllaRunList(t, router, "", viewer.bearer)
	assertScyllaRunList(t, router, "?responsible=me", viewer.bearer)
	scyllaRunHTTP(t, router, http.MethodGet, "/api/runs?projectId="+project.ID, nil, viewer.bearer, http.StatusForbidden)
	scyllaRunHTTP(t, router, http.MethodGet, wait(mine.ID), nil, viewer.bearer, http.StatusForbidden)
	scyllaRunHTTP(t, router, http.MethodGet, detail(mine.ID), nil, viewer.bearer, http.StatusForbidden)
	scyllaRunHTTP(t, router, http.MethodGet, detail(replacement.ID), nil, owner.bearer, http.StatusOK)
	scyllaRunHTTP(t, router, http.MethodGet, wait(replacement.ID), nil, owner.bearer, http.StatusOK)
}

func TestScyllaExecutionRunHTTPMissingAccessCannotPermitConcurrentDispatch(t *testing.T) {
	f := newScyllaRunReadFixture(t)
	authRouter := f.router(f.reader, nil)
	_ = registerScyllaRunActor(t, authRouter, "scylla-race-admin")
	owner := registerScyllaRunActor(t, authRouter, "scylla-race-owner")
	viewer := registerScyllaRunActor(t, authRouter, "scylla-race-viewer")
	outsider := registerScyllaRunActor(t, authRouter, "scylla-race-outsider")
	project := writeScyllaRunProject(t, authRouter, owner, domain.Project{
		ID: "scylla-run-race", Name: "Dispatch race",
		Members: []domain.ProjectMember{{UserID: viewer.id, Role: domain.ProjectRoleViewer}},
	})
	const key = "publish-between-guard-and-handler"
	id, err := scylladb.RunIDForDispatch(project.ID, key)
	if err != nil {
		t.Fatal(err)
	}
	missed := make(chan struct{})
	resume := make(chan struct{})
	// This wrapper observes the real ScyllaDB miss and pauses only its
	// return. The concurrent creation commits through a second real client.
	barrier := &scyllaRunAccessBarrier{AccessReader: f.reader, id: id, missed: missed, resume: resume, ctx: f.ctx}
	entered := false
	router := f.router(barrier, func(c *gin.Context) {
		// A harmless downstream witness avoids enabling unimplemented
		// lifecycle/approval storage in this focused read fixture.
		entered = true
		c.Status(http.StatusNoContent)
	})
	path := "/api/runs/" + id + "/approve"
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}")).WithContext(f.ctx)
	req.Header.Set("Authorization", outsider.bearer["Authorization"])
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		router.ServeHTTP(recorder, req)
	}()
	select {
	case <-missed:
	case <-done:
		t.Fatal("request did not observe the initial ScyllaDB miss")
	case <-f.ctx.Done():
		t.Fatal("timed out before the initial ScyllaDB miss")
	}

	created := f.create(t, project.ID, key, owner.id, "running")
	if created.ID != id {
		t.Fatal("the dispatch did not create the exact requested run ID")
	}
	if run, found, err := f.reader.RunAccess(id); err != nil || !found || run.ProjectID != project.ID {
		t.Fatalf("the second connection could not read the newly published run: %t, %v", found, err)
	}
	close(resume)
	select {
	case <-done:
	case <-f.ctx.Done():
		t.Fatal("guard did not finish the held request")
	}
	if recorder.Code != http.StatusNotFound || entered {
		t.Fatalf("a request authorized against a miss reached a new run: status=%d, handler=%t", recorder.Code, entered)
	}
	scyllaRunHTTP(t, router, http.MethodPost, path, nil, outsider.bearer, http.StatusForbidden)
	scyllaRunHTTP(t, router, http.MethodPost, path, nil, viewer.bearer, http.StatusForbidden)
	if entered {
		t.Fatal("an outsider or a read-only project member reached the write handler")
	}
	scyllaRunHTTP(t, router, http.MethodPost, path, nil, owner.bearer, http.StatusNoContent)
	if !entered {
		t.Fatal("the owner was incorrectly prevented from reaching an existing-run handler")
	}
}

type scyllaRunAccessBarrier struct {
	runstore.AccessReader
	id     string
	ctx    context.Context
	missed chan<- struct{}
	resume <-chan struct{}
}

func (barrier *scyllaRunAccessBarrier) RunAccess(id string) (runstore.Access, bool, error) {
	access, found, err := barrier.AccessReader.RunAccess(id)
	if id == barrier.id && err == nil && !found {
		close(barrier.missed)
		select {
		case <-barrier.resume:
		case <-barrier.ctx.Done():
			return runstore.Access{}, false, barrier.ctx.Err()
		}
	}
	return access, found, err
}

type scyllaRunReadFixture struct {
	ctx    context.Context
	reader *scylladb.RunsRepo
	writer *scylladb.RunsRepo
	d      deps
}

func newScyllaRunReadFixture(t *testing.T) *scyllaRunReadFixture {
	t.Helper()
	ctx, writer, reader, keyspace := newScyllaHTTPFixture(t)
	accounts, err := scylladb.OpenAccountsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := scylladb.OpenTokensRepo(ctx, reader, keyspace, accounts)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := scylladb.OpenProjectsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	const secret = "scylla-run-http-fixture-session-signing-key"
	t.Setenv("AGENTFLOW_SESSION_SECRET", secret)
	t.Setenv("AGENTFLOW_ALLOW_SIGNUP", "true")
	t.Setenv("AGENTFLOW_TRUST_IDENTITY_HEADERS", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	d := deps{fixedExecution: true, accountStore: accounts, tokenStore: tokens, projectAccess: projects,
		projectSettings: projects, passwordAttempts: newPasswordLimiter()}
	readRuns, err := scylladb.OpenRunsRepo(ctx, reader, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	writeRuns, err := scylladb.OpenRunsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	return &scyllaRunReadFixture{ctx: ctx, reader: readRuns, writer: writeRuns, d: d}
}

func (f *scyllaRunReadFixture) router(access runstore.AccessReader, guardedWrite gin.HandlerFunc) *gin.Engine {
	d := f.d
	d.runAccess = access
	g := gin.New()
	tokens := &tokenHandlers{deps: &d}
	accounts := &authHandlers{deps: &d}
	projects := &projectsHandlers{deps: &d, store: d.projectAccess.(*scylladb.ProjectsRepo)}
	runs := &runsHandlers{deps: &d, fixedHeaderLister: f.reader, detailsReader: f.reader}
	g.Use(tokens.userAccessAuth(), d.runWriteGuard(), d.assetWriteGuard())
	g.POST("/api/auth/register", accounts.authRegister)
	g.POST("/api/auth/tokens", tokens.authTokens)
	g.GET("/api/projects/:id", projects.project)
	g.PUT("/api/projects", projects.projects)
	g.GET("/api/runs", runs.runs)
	g.GET("/api/runs/:id", runs.run)
	g.GET("/api/runs/:id/wait", runs.waitRun)
	if guardedWrite != nil {
		g.POST("/api/runs/:id/approve", guardedWrite)
	}
	return g
}

func (f *scyllaRunReadFixture) create(t *testing.T, project, key string, responsible int64, status string) domain.Run {
	t.Helper()
	const workflowID = "scylla-run-http-flow"
	proposed := domain.Run{WorkflowID: workflowID, Status: status, Input: "fixture",
		ExecutionContext: domain.TelemetryContext{ProjectID: project, ResponsibleUserID: responsible,
			ExecutionRunnerID: "scylla-fixture-runner", ExecutionMode: domain.ExecutionModeRunner, ExecutionPinned: true},
		WorkflowSnapshot: domain.WorkflowDefinition{ID: workflowID, Name: "Fixture LOOP", ProjectID: project,
			Nodes: []domain.WorkflowNode{{ID: "gate", Type: "approval", Name: "Review"}}},
		Nodes: map[string]*domain.NodeRun{"gate": {NodeID: "gate", Status: "pending", Output: "private-node-detail"}},
	}
	entry := runstore.Dispatch{ProjectID: project, DispatchKey: key, Fingerprint: strings.Repeat("a", 64)}
	run, created, err := f.writer.CreateDispatchedRunContext(f.ctx, proposed, entry)
	if err != nil || !created {
		t.Fatalf("native ScyllaDB dispatch fixture was not committed: %t, %v", created, err)
	}
	return run
}

type scyllaRunHTTPActor struct {
	id     int64
	bearer map[string]string
}

func registerScyllaRunActor(t *testing.T, router http.Handler, login string) scyllaRunHTTPActor {
	t.Helper()
	response := scyllaRunHTTP(t, router, http.MethodPost, "/api/auth/register",
		map[string]string{"login": login, "password": "fixture-only-scylla-run-password"}, nil, http.StatusOK)
	var user struct{ User auth.User }
	cookies := response.Result().Cookies()
	if json.Unmarshal(response.Body.Bytes(), &user) != nil || user.User.ID <= 0 || len(cookies) != 1 {
		t.Fatal("real auth route did not create a ScyllaDB account and signed cookie")
	}
	tokenResponse := scyllaRunHTTP(t, router, http.MethodPost, "/api/auth/tokens", map[string]string{"name": "run read fixture"},
		map[string]string{"Cookie": cookies[0].Name + "=" + cookies[0].Value}, http.StatusCreated)
	var issued struct {
		Token string
	}
	if json.Unmarshal(tokenResponse.Body.Bytes(), &issued) != nil || !strings.HasPrefix(issued.Token, "afp_") {
		t.Fatal("real auth route did not issue a ScyllaDB API token")
	}
	return scyllaRunHTTPActor{id: user.User.ID, bearer: map[string]string{"Authorization": "Bearer " + issued.Token}}
}

func writeScyllaRunProject(t *testing.T, router http.Handler, owner scyllaRunHTTPActor, proposed domain.Project) domain.Project {
	t.Helper()
	recorder := scyllaRunHTTP(t, router, http.MethodPut, "/api/projects", proposed, owner.bearer, http.StatusOK)
	var project domain.Project
	if err := json.Unmarshal(recorder.Body.Bytes(), &project); err != nil || project.ID != proposed.ID ||
		project.OwnerID != owner.id || project.MembersVersion == "" {
		t.Fatalf("real project route did not persist owner and roster: %v", err)
	}
	return project
}

func scyllaRunHTTP(t *testing.T, router http.Handler, verb, path string, body any, headers map[string]string, want int) *httptest.ResponseRecorder {
	t.Helper()
	headersWithOrigin := map[string]string{"Origin": "http://example.com"}
	for name, value := range headers {
		headersWithOrigin[name] = value
	}
	response := requestWithHeaders(t, router, verb, path, body, headersWithOrigin)
	if response.Code != want {
		// Authentication failures must not expose cookies or bearer values.
		t.Fatalf("%s %s returned %d, want %d", verb, path, response.Code, want)
	}
	return response
}

func assertScyllaRunList(t *testing.T, router http.Handler, query string, headers map[string]string, want ...string) {
	t.Helper()
	response := scyllaRunHTTP(t, router, http.MethodGet, "/api/runs"+query, nil, headers, http.StatusOK)
	var runs []domain.Run
	if err := json.Unmarshal(response.Body.Bytes(), &runs); err != nil || runs == nil {
		t.Fatalf("actual list endpoint did not return a JSON list: %v", err)
	}
	ids := make([]string, 0, len(runs))
	for _, summary := range runs {
		ids = append(ids, summary.ID)
		if len(summary.WorkflowSnapshot.Nodes) != 0 || strings.Contains(response.Body.String(), "private-node-detail") {
			t.Fatal("summary route exposed full run data")
		}
	}
	if !slices.Equal(ids, want) {
		t.Fatalf("run list = %v, want %v", ids, want)
	}
}
