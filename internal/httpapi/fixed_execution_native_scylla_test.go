// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bufio"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

type nativeHTTPRunnerStore struct {
	*scylladb.RunnersRepo
	*scylladb.RunnerTasksRepo
}

func requireNativeHTTPStore[T any](t *testing.T, open func() (T, error)) T {
	t.Helper()
	v, err := open()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestScyllaNativeExecutionHTTPDispatchApprovalAndScopedLiveOutput(t *testing.T) {
	ctx, _, session, keyspace := newScyllaHTTPFixture(t)
	t.Setenv("AGENTFLOW_SESSION_SECRET", "scylla-native-http-fixture-session-key")
	t.Setenv("AGENTFLOW_ALLOW_SIGNUP", "true")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	t.Setenv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN", "")
	accounts := requireNativeHTTPStore(t, func() (*scylladb.AccountsRepo, error) { return scylladb.OpenAccountsRepo(ctx, session, keyspace) })
	projects := requireNativeHTTPStore(t, func() (*scylladb.ProjectsRepo, error) { return scylladb.OpenProjectsRepo(ctx, session, keyspace) })
	tokens := requireNativeHTTPStore(t, func() (*scylladb.TokensRepo, error) { return scylladb.OpenTokensRepo(ctx, session, keyspace, accounts) })
	runners := requireNativeHTTPStore(t, func() (*scylladb.RunnersRepo, error) {
		return scylladb.OpenRunnersRepo(ctx, session, keyspace, accounts, projects)
	})
	tasks := requireNativeHTTPStore(t, func() (*scylladb.RunnerTasksRepo, error) {
		return scylladb.OpenRunnerTasksRepo(ctx, session, keyspace, runners)
	})
	runs := requireNativeHTTPStore(t, func() (*scylladb.RunsRepo, error) { return scylladb.OpenRunsRepo(ctx, session, keyspace) })
	blobs := requireNativeHTTPStore(t, func() (*scylladb.ArtifactsRepo, error) { return scylladb.OpenArtifactsRepo(ctx, session, keyspace) })
	admission := requireNativeHTTPStore(t, func() (*scylladb.FixedAdmissionCoordinator, error) {
		return scylladb.OpenFixedAdmissionCoordinator(ctx, session, keyspace, runs, runners)
	})
	claims := requireNativeHTTPStore(t, func() (*scylladb.FixedWorkerClaims, error) { return scylladb.OpenFixedWorkerClaims(admission) })
	sandboxes := requireNativeHTTPStore(t, func() (*scylladb.SandboxRepo, error) { return scylladb.OpenSandboxRepo(ctx, session, keyspace) })
	assets := requireNativeHTTPStore(t, func() (*scylladb.AssetsRepo, error) {
		return scylladb.OpenAssetsRepo(ctx, session, keyspace, sandboxes)
	})
	credentials := requireNativeHTTPStore(t, func() (*scylladb.ProjectCredentialsRepo, error) {
		return scylladb.OpenProjectCredentialsRepo(ctx, session, keyspace, projects, accounts)
	})
	workflows := requireNativeHTTPStore(t, func() (*scylladb.WorkflowsRepo, error) {
		return scylladb.OpenWorkflowsRepo(ctx, session, keyspace, workflowstore.Lookups{
			Sandbox: sandboxes.LookupWorkflowSandbox, AgentScopes: assets.ValidateWorkflowAgentScopes,
			CredentialBindings: credentials.ValidateWorkflowCredentialBindings,
		})
	})
	repositories := requireNativeHTTPStore(t, func() (*scylladb.RepositoriesRepo, error) {
		return scylladb.OpenRepositoriesRepo(ctx, session, keyspace, projects)
	})
	issues := requireNativeHTTPStore(t, func() (*scylladb.IssuesRepo, error) {
		return scylladb.OpenIssuesRepo(ctx, session, keyspace, projects, accounts)
	})
	issueClosure := requireNativeHTTPStore(t, func() (issuestore.Closure, error) {
		return scylladb.NewIssueExecutionClosure(issues, runs, tasks)
	})
	httpRuns := requireNativeHTTPStore(t, func() (*scylladb.ExecutionRunHTTPRepo, error) {
		return scylladb.OpenExecutionRunHTTPRepo(runs, blobs, tasks)
	})
	actions := requireNativeHTTPStore(t, func() (NativeFixedRunCommands, error) {
		return NewScyllaFixedRunCommands(runs, blobs, admission, tasks, nil)
	})
	router, background, err := NewScyllaExecutionServer(ctx, ExecutionHTTPStorage{
		Runs: httpRuns, Projects: projects, Accounts: accounts, Tokens: tokens, Workflows: workflows, Issues: issues, IssueClosure: issueClosure,
		Repositories: repositories, ProjectCredentials: credentials, Assets: assets, Sandboxes: sandboxes,
	}, nativeHTTPRunnerStore{runners, tasks}, actions)
	if err != nil {
		t.Fatal(err)
	}
	defer background.Stop()
	client := &http.Client{Timeout: 8 * time.Second}
	server := httptest.NewServer(router)
	defer server.Close()
	request := func(method, path string, payload any, headers map[string]string, status int, dst any) {
		t.Helper()
		scyllaRunnerRequest(t, ctx, client, server.URL, method, path, payload, headers, status, dst)
	}
	register := func(login string) (int64, map[string]string) {
		t.Helper()
		response := requestWithHeaders(t, router, http.MethodPost, "/api/auth/register",
			map[string]string{"login": login, "password": "native-fixture-account-password"}, map[string]string{"Origin": "http://example.com"})
		var result struct{ User auth.User }
		cookies := response.Result().Cookies()
		if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &result) != nil || result.User.ID == 0 || len(cookies) != 1 {
			t.Fatalf("register %s returned HTTP %d with no application session", login, response.Code)
		}
		return result.User.ID, map[string]string{"Cookie": cookies[0].Name + "=" + cookies[0].Value}
	}
	ownerID, owner := register("native-http-owner")
	memberID, member := register("native-http-member")
	viewerID, viewer := register("native-http-viewer")
	outsiderID, outsider := register("native-http-outsider")
	var token struct{ Token string }
	request(http.MethodPost, "/api/auth/tokens", map[string]any{"name": "Hub fixture", "expiresInDays": 1}, member, http.StatusCreated, &token)
	hub := map[string]string{"Authorization": "Bearer " + token.Token}
	const projectID, otherID, workflowID = "native-api-project", "other-api-project", "native-api-workflow"
	if err := projects.PutProject(domain.Project{ID: projectID, Name: "Fixed execution", OwnerID: ownerID,
		Members: []domain.ProjectMember{{UserID: memberID, Role: domain.ProjectRoleMember}, {UserID: viewerID, Role: domain.ProjectRoleViewer}}}); err != nil {
		t.Fatal(err)
	}
	if err := projects.PutProject(domain.Project{ID: otherID, Name: "Other project", OwnerID: outsiderID}); err != nil {
		t.Fatal(err)
	}
	t.Run("issue_closure", func(t *testing.T) {
		var added issueDeletionView
		request(http.MethodPost, "/api/issues", domain.Issue{ProjectID: projectID, Title: "Close via native API"}, member, http.StatusOK, &added)
		if added.ID == "" || !added.ClosureAllowed || added.DeletionAllowed {
			t.Fatalf("created Issue capabilities: id=%q close=%t delete=%t", added.ID, added.ClosureAllowed, added.DeletionAllowed)
		}
		path := "/api/issues/" + added.ID
		request(http.MethodPost, path+"/close", nil, viewer, http.StatusForbidden, nil)
		request(http.MethodPost, path+"/reopen", nil, outsider, http.StatusForbidden, nil)
		var closed issueDeletionView
		request(http.MethodPost, path+"/close", nil, hub, http.StatusOK, &closed)
		if closed.ID != added.ID || closed.Status != "closed" || closed.CloseSource != "manual" || !closed.ReopenAllowed ||
			closed.ClosureAllowed || closed.DeletionAllowed || len(closed.Operations) != len(added.Operations)+1 ||
			closed.Operations[len(closed.Operations)-1].ActorUserID != memberID {
			t.Fatalf("native close receipt: status=%q reopen=%t operations=%d", closed.Status, closed.ReopenAllowed, len(closed.Operations))
		}
		var reopened issueDeletionView
		request(http.MethodPost, path+"/reopen", nil, owner, http.StatusOK, &reopened)
		if reopened.ID != added.ID || reopened.Status != "todo" || !reopened.ClosureAllowed || reopened.ReopenAllowed ||
			len(reopened.Operations) != len(closed.Operations)+1 {
			t.Fatalf("native reopen receipt: status=%q close=%t operations=%d", reopened.Status, reopened.ClosureAllowed, len(reopened.Operations))
		}
		request(http.MethodPost, path+"/reopen", nil, owner, http.StatusConflict, nil)
	})
	const profileID = "native-api-sandbox"
	request(http.MethodPut, "/api/sandboxes", domain.SandboxProfile{
		ID: profileID, ProjectID: projectID, Name: "Native Shell", Driver: domain.SandboxDriverNative,
	}, owner, http.StatusOK, nil)
	var stored domain.WorkflowDefinition
	request(http.MethodPut, "/api/workflows", domain.WorkflowDefinition{
		ID: workflowID, ProjectID: projectID, Name: "Native shell then approval", SandboxProfileID: profileID,
		Nodes: []domain.WorkflowNode{{ID: "shell", Type: "script", Script: "printf 'fixture output\\n'"},
			{ID: "review", Type: "approval"}},
		Edges: []domain.WorkflowEdge{{ID: "review-on-success", Source: "shell", Target: "review", When: "success"}},
	}, owner, http.StatusOK, &stored)
	request(http.MethodPost, "/api/workflows/"+workflowID+"/publish", nil, owner, http.StatusOK, &stored)
	var bind struct{ Code string }
	request(http.MethodPost, "/api/runners/bind-codes", nil, owner, http.StatusOK, &bind)
	var machine struct{ RunnerID, SessionToken string }
	request(http.MethodPost, "/runners/register", map[string]any{
		"name": "native-http-fixture", "os": "darwin", "arch": "arm64", "version": domain.RunnerVersionBoundWorkspaceIdentity,
		"nativeSandboxAvailable": true, "runtimes": []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}},
	}, map[string]string{"Authorization": "Bearer " + bind.Code}, http.StatusOK, &machine)
	request(http.MethodPut, "/api/runners/"+machine.RunnerID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
	runnerHeaders := map[string]string{"Authorization": "Bearer " + machine.SessionToken}
	const dispatchPath = "/api/runs/dispatch"
	const key = "native-http-linked-run"
	byKey := "/api/runs/by-dispatch-key/" + key + "?projectId=" + projectID
	dispatch := map[string]string{"workflowId": workflowID, "projectId": projectID, "runnerId": machine.RunnerID, "dispatchKey": key, "input": "hub input"}
	request(http.MethodPost, dispatchPath, dispatch, nil, http.StatusUnauthorized, nil)
	request(http.MethodPost, dispatchPath, dispatch, viewer, http.StatusForbidden, nil)
	request(http.MethodPost, dispatchPath, dispatch, outsider, http.StatusForbidden, nil)
	request(http.MethodGet, byKey, nil, member, http.StatusNotFound, nil)
	var run domain.Run
	request(http.MethodPost, dispatchPath, dispatch, hub, http.StatusCreated, &run)
	if run.ID == "" || run.ExecutionContext.ResponsibleUserID != memberID || run.Status != "queued" {
		t.Fatalf("unexpected dispatch receipt: id=%s status=%s actor=%d", run.ID, run.Status, run.ExecutionContext.ResponsibleUserID)
	}
	request(http.MethodGet, byKey, nil, outsider, http.StatusForbidden, nil)
	runPath := "/api/runs/" + run.ID
	request(http.MethodGet, runPath, nil, viewer, http.StatusOK, nil)
	request(http.MethodGet, runPath, nil, outsider, http.StatusForbidden, nil)
	request(http.MethodPost, runPath+"/cancel", nil, owner, http.StatusNotImplemented, nil)
	unsupported := stored
	unsupported.ID, unsupported.Revision = "native-unsupported-workflow", 0
	unsupported.Nodes = []domain.WorkflowNode{{ID: "review-only", Type: "approval"}}
	unsupported.Edges = nil
	request(http.MethodPut, "/api/workflows", unsupported, owner, http.StatusOK, nil)
	request(http.MethodPost, "/api/workflows/"+unsupported.ID+"/publish", nil, owner, http.StatusOK, nil)
	request(http.MethodPost, dispatchPath, map[string]string{"workflowId": unsupported.ID, "projectId": projectID,
		"runnerId": machine.RunnerID, "dispatchKey": "native-unsupported-key"}, member, http.StatusNotImplemented, nil)
	request(http.MethodGet, "/api/runs/by-dispatch-key/native-unsupported-key?projectId="+projectID, nil, member, http.StatusNotFound, nil)
	if _, err := admission.PromoteNativeRunner(ctx, machine.RunnerID); err != nil {
		t.Fatal(err)
	}
	held, found, err := runs.ReadFixedRunAdmission(ctx, run.ID)
	if err != nil || !found || held.State != scylladb.FixedAdmissionHeld {
		t.Fatalf("promote native run: state=%s err=%v", held.State, err)
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	guard := scylladb.WorkerClaimGuard{RunID: run.ID, OperationID: op, Epoch: 1}
	grant, err := claims.Claim(ctx, held.Ticket, "native-http-fixture-worker", guard, 25*time.Second, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	fence := scylladb.FixedWorkerLeaseFence{FirstClaim: guard, WorkerID: grant.WorkerID, Generation: grant.Generation}
	script, err := scylladb.BuildFixedNativeScriptTask(held.Run)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := runs.PrepareFixedNativeScript(ctx, fence, script)
	if err != nil {
		t.Fatal(err)
	}
	if err := tasks.PutRunnerTask(prepared.Task); err != nil {
		t.Fatal(err)
	}
	var claim struct{ Task domain.RunnerTask }
	request(http.MethodPost, "/runners/tasks/claim", map[string]any{"availableRuntimes": []string{"terminal"}, "supportsTaskAttempt": true, "noWait": true},
		runnerHeaders, http.StatusOK, &claim)
	if claim.Task.ID != script.ID || claim.Task.Attempt != 1 {
		t.Fatal("Runner did not claim the exact persisted native task")
	}
	runnerHeaders[domain.RunnerTaskAttemptHeader] = "1"
	taskPath := "/runners/tasks/" + script.ID
	request(http.MethodPost, taskPath+"/start", map[string]int{"attempt": 1}, runnerHeaders, http.StatusOK, nil)
	stream, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+runPath+"/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	stream.Header.Set("Cookie", viewer["Cookie"])
	response, err := client.Do(stream)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("authorized stream returned HTTP %d", response.StatusCode)
	}
	scanner := bufio.NewScanner(response.Body)
	readFrame := func() (run domain.Run, log []domain.LogRecord) {
		t.Helper()
		for scanner.Scan() {
			if data, ok := strings.CutPrefix(scanner.Text(), "data: "); ok {
				var frame struct {
					Run      domain.Run
					LogDelta []domain.LogRecord
				}
				if err := json.Unmarshal([]byte(data), &frame); err != nil {
					t.Fatal(err)
				}
				return frame.Run, frame.LogDelta
			}
		}
		t.Fatalf("read run stream frame: %v", scanner.Err())
		return domain.Run{}, nil
	}
	initial, _ := readFrame()
	request(http.MethodPost, taskPath+"/events", map[string]any{"attempt": 1, "events": []domain.RunnerTaskEvent{
		{Seq: 1, Type: "stdout", Data: "fixture streamed while still running", Ts: time.Now().UTC()},
	}}, runnerHeaders, http.StatusOK, nil)
	latest, logs := readFrame()
	if latest.Revision != initial.Revision || len(logs) != 1 || logs[0].Body != "fixture streamed while still running" {
		t.Fatalf("independent Runner output did not stream on the same revision: %d → %d", initial.Revision, latest.Revision)
	}
	response.Body.Close()
	request(http.MethodPost, taskPath+"/complete", map[string]any{"attempt": 1, "status": "success", "exitCode": 0,
		"outputs": domain.RunnerTaskOutputs{WorkspaceIdentity: strings.Repeat("a", 64)}}, runnerHeaders, http.StatusOK, nil)
	waiting, err := runs.CompleteFixedNativeScript(ctx, fence, tasks, blobs)
	if err != nil || waiting.Status != "waiting" || waiting.Nodes["review"] == nil {
		t.Fatalf("original shell result did not enter review: status=%s err=%v", waiting.Status, err)
	}
	snapshot := waiting.Nodes["review"]
	decision := domain.HumanDecision{NodeID: "review", Context: "reviewed original output", Expected: &domain.NodeDecisionExpectation{
		Status: snapshot.Status, Attempt: snapshot.Attempt, ReworkCount: snapshot.ReworkCount}}
	request(http.MethodPost, runPath+"/approve", decision, viewer, http.StatusForbidden, nil)
	request(http.MethodPost, runPath+"/approve", decision, outsider, http.StatusForbidden, nil)
	request(http.MethodPost, runPath+"/approve", domain.HumanDecision{NodeID: "review"}, member, http.StatusBadRequest, nil)
	stale := decision
	wrong := *decision.Expected
	wrong.Attempt++
	stale.Expected = &wrong
	request(http.MethodPost, runPath+"/approve", stale, member, http.StatusConflict, nil)
	wrong = *decision.Expected
	wrong.ReworkCount++
	request(http.MethodPost, runPath+"/approve", stale, member, http.StatusConflict, nil)
	wrong = *decision.Expected
	wrong.Status = "running"
	request(http.MethodPost, runPath+"/approve", stale, member, http.StatusConflict, nil)
	request(http.MethodPost, runPath+"/approve", decision, member, http.StatusOK, nil)
	request(http.MethodPost, runPath+"/approve", decision, member, http.StatusConflict, nil)
	var lookup struct {
		ID       string                     `json:"id"`
		Status   string                     `json:"status"`
		Revision int                        `json:"revision"`
		Nodes    map[string]*domain.NodeRun `json:"nodes"`
		Settled  bool                       `json:"dispatchSettled"`
	}
	request(http.MethodGet, byKey, nil, viewer, http.StatusOK, &lookup)
	if lookup.ID != run.ID || lookup.Status != "succeeded" || lookup.Settled || lookup.Nodes["review"] == nil || lookup.Nodes["review"].Approval == nil {
		t.Fatal("by-key response did not preserve the original approved run and outstanding reservation")
	}
	request(http.MethodPost, "/runners/disconnect", nil, runnerHeaders, http.StatusOK, nil)
	var replay domain.Run
	request(http.MethodPost, dispatchPath, dispatch, hub, http.StatusCreated, &replay)
	if replay.ID != run.ID || replay.Revision != lookup.Revision {
		t.Fatal("exact replay after Runner disconnect changed the original run")
	}
	dispatch["input"] = "changed hub input"
	request(http.MethodPost, dispatchPath, dispatch, member, http.StatusConflict, nil)
}
