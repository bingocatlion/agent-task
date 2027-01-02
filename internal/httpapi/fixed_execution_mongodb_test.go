// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoFixedExecutionHTTPStandaloneAuthDispatchAndReview(t *testing.T) {
	const projectID, workflowID, sandboxID = "standalone-http-project", "standalone-http-workflow", "standalone-http-sandbox"
	var countWorkflowReads atomic.Bool
	var workflowReads atomic.Int32
	var openingWorkflowRead atomic.Int64
	var editWorkflow func() error
	var editErr error
	monitor := &event.CommandMonitor{
		Started: func(_ context.Context, command *event.CommandStartedEvent) {
			if !countWorkflowReads.Load() || command.CommandName != "find" ||
				command.Command.Lookup("find").StringValue() != "execution_workflows" ||
				!bytes.Contains(command.Command.Lookup("filter").Value, []byte(workflowID)) {
				return
			}
			workflowReads.Add(1)
			openingWorkflowRead.CompareAndSwap(0, command.RequestID)
		},
		Succeeded: func(_ context.Context, command *event.CommandSucceededEvent) {
			if !countWorkflowReads.Load() || command.CommandName != "find" ||
				!openingWorkflowRead.CompareAndSwap(command.RequestID, -1) || editWorkflow == nil {
				return
			}
			// The catalog writer uses a separate transaction after the API's
			// opening read and before its dispatch transaction checks revision.
			countWorkflowReads.Store(false)
			editErr = editWorkflow()
			editWorkflow = nil
			countWorkflowReads.Store(true)
		},
	}
	ctx, db := newHTTPMongoExecutionFixture(t, monitor)
	keys, err := credcrypt.Parse("http-git-fixture:" + base64.StdEncoding.EncodeToString([]byte(strings.Repeat("k", 32))))
	if err != nil {
		t.Fatal(err)
	}
	stores, _, err := executionmongo.OpenExecutionStores(ctx, db, keys)
	if err != nil {
		t.Fatal(err)
	}
	lifecycle, err := executionmongo.NewFixedTargetLifecycle(stores.Runs, executionmongo.FixedTargetSettings{})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := engine.NewFixedRunnerRuntime(runtime.NewManager(t.TempDir()), stores.Workflows, stores.Assets,
		engine.ExecutionConfiguration{Projects: stores.Projects, Accounts: stores.Accounts, Issues: stores.Issues,
			ProjectCredentials: stores.ProjectCredentials, Repositories: stores.Repositories, Runners: stores.Runners},
		engine.ExecutionRuntimeStores{Lifecycle: lifecycle, Instances: stores.Instances, Workspaces: stores.Runs,
			Artifacts: stores.Runs, Timeline: stores.Runs})
	if err != nil {
		t.Fatal(err)
	}
	worker.ConfigureExecution("standalone-http-worker", "standalone-http-host", 20*time.Second, true)
	workerContext, cancelWorker := context.WithCancel(ctx)
	worker.StartClaimLoop(workerContext)
	t.Cleanup(func() {
		cancelWorker()
		drainContext, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		_ = worker.Drain(drainContext)
	})

	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "false")
	t.Setenv("AGENTFLOW_ALLOW_SIGNUP", "true")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "isolated-standalone-http-fixture-signing-secret")
	t.Setenv("AGENTFLOW_TRUST_IDENTITY_HEADERS", "true")
	router, background, err := NewFixedExecutionServer(ctx, worker, ExecutionHTTPStorage{
		Runs: stores.Runs, Projects: stores.Projects, Accounts: stores.Accounts, Tokens: stores.Tokens,
		Workflows: stores.Workflows, Issues: stores.Issues, Repositories: stores.Repositories, ProjectCredentials: stores.ProjectCredentials,
		Assets: stores.Assets, Sandboxes: stores.Assets, Workspaces: stores.Runs, GitHTTPS: stores.GitHTTPS,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(background.Stop)

	call := func(method, path string, body any, headers map[string]string, status int) *httptest.ResponseRecorder {
		t.Helper()
		response := requestWithHeaders(t, router, method, path, body, headers)
		if response.Code != status {
			t.Fatalf("%s %s returned status %d, want %d", method, path, response.Code, status)
		}
		return response
	}
	decodeResponse := func(response *httptest.ResponseRecorder, value any) {
		t.Helper()
		if err := json.Unmarshal(response.Body.Bytes(), value); err != nil {
			t.Fatal(err)
		}
	}
	call(http.MethodGet, "/api/health", nil, nil, http.StatusOK)
	call(http.MethodGet, "/api/projects", nil, nil, http.StatusUnauthorized)
	call(http.MethodGet, "/api/projects", nil, map[string]string{"Cookie": authCookieName + "=forged"}, http.StatusUnauthorized)
	var guestSession struct {
		AuthRequired  bool   `json:"authRequired"`
		ExecutionMode string `json:"executionMode"`
		User          struct {
			IsGuest bool `json:"isGuest"`
		} `json:"user"`
	}
	decodeResponse(call(http.MethodGet, "/api/auth/current", nil, map[string]string{"Staffname": "standalone-owner"}, http.StatusOK), &guestSession)
	if !guestSession.AuthRequired || !guestSession.User.IsGuest || guestSession.ExecutionMode != "fixed-runner" {
		t.Fatal("standalone session incorrectly allowed gateway identity or omitted fixed mode")
	}
	const password = "standalone-fixture-only-password"
	register := func(login string) (domain.User, map[string]string) {
		t.Helper()
		origin := map[string]string{"Origin": "http://example.com"}
		input := map[string]string{"login": login, "password": password}
		response := call(http.MethodPost, "/api/auth/register", input, origin, http.StatusOK)
		var receipt struct {
			User domain.User `json:"user"`
		}
		decodeResponse(response, &receipt)
		for _, cookie := range response.Result().Cookies() {
			if cookie.Name == authCookieName && cookie.HttpOnly && cookie.Value != "" && receipt.User.ID > 0 {
				return receipt.User, map[string]string{"Cookie": cookie.Name + "=" + cookie.Value, "Origin": origin["Origin"]}
			}
		}
		t.Fatal("registration did not issue a signed HttpOnly session and persisted identity")
		return domain.User{}, nil
	}
	_, adminCookie := register("standalone-bootstrap")
	owner, ownerCookie := register("standalone-owner")
	viewer, viewerCookie := register("standalone-viewer")
	_, outsiderCookie := register("standalone-outsider")
	passwordLogin := call(http.MethodPost, "/api/auth/password", map[string]string{"login": owner.LoginName, "password": password},
		map[string]string{"Origin": "http://example.com"}, http.StatusOK)
	if len(passwordLogin.Result().Cookies()) == 0 {
		t.Fatal("password login did not return a signed session")
	}

	const gitHost = "standalone-git.example.invalid:8443"
	const gitPolicy = "/api/platform/git-https-hosts"
	hostPolicy := map[string]any{"host": gitHost, "platform": "other", "addresses": []string{"10.11.12.13"}}
	call(http.MethodPost, gitPolicy, hostPolicy, ownerCookie, http.StatusForbidden)
	createdHost := call(http.MethodPost, gitPolicy, hostPolicy, adminCookie, http.StatusCreated)
	revision := createdHost.Header().Get("ETag")
	if revision == "" {
		t.Fatal("Git HTTPS host creation returned no revision")
	}
	call(http.MethodGet, gitPolicy, nil, ownerCookie, http.StatusForbidden)
	var choices []gitcredentialstore.HTTPSHostChoice
	choiceResponse := call(http.MethodGet, "/api/git-https-hosts", nil, ownerCookie, http.StatusOK)
	decodeResponse(choiceResponse, &choices)
	if len(choices) != 1 || choices[0].Host != gitHost || strings.Contains(choiceResponse.Body.String(), "10.11.12.13") {
		t.Fatal("Git HTTPS host listing exposed more than the host selector")
	}
	const fixtureGitToken = "standalone-fixture-opaque-git-secret"
	gitPath := fmt.Sprintf("/api/users/%d/git-http-credentials", owner.ID)
	gitInput := map[string]string{"host": "https://" + gitHost, "name": "Repo credential", "platform": "other", "token": fixtureGitToken}
	call(http.MethodPut, gitPath, gitInput, outsiderCookie, http.StatusForbidden)
	call(http.MethodPut, gitPath, gitInput, map[string]string{"Cookie": ownerCookie["Cookie"], "Origin": "https://foreign.example.invalid"}, http.StatusForbidden)
	savedCredential := call(http.MethodPut, gitPath, gitInput, ownerCookie, http.StatusOK)
	var credentials []domain.GitHTTPCredential
	decodeResponse(savedCredential, &credentials)
	if len(credentials) != 1 || credentials[0].Host != gitHost || credentials[0].ID == "" ||
		strings.Contains(savedCredential.Body.String(), fixtureGitToken) {
		t.Fatal("Git HTTPS credential response did not contain only the scoped metadata")
	}
	checkout, err := stores.GitHTTPS.ResolveGitHTTPSCheckout(ctx, owner.ID, []string{gitHost})
	if err != nil || checkout.Credentials[gitHost].Token != fixtureGitToken ||
		len(checkout.Origins[gitHost]) != 1 || checkout.Origins[gitHost][0] != "10.11.12.13" {
		t.Fatalf("authored credential and host policy did not reach the same MongoDB checkout reader: %v", err)
	}
	call(http.MethodDelete, gitPolicy+"/"+gitHost, nil,
		map[string]string{"Cookie": adminCookie["Cookie"], "Origin": adminCookie["Origin"], "If-Match": "\"stale\""},
		http.StatusPreconditionFailed)
	call(http.MethodDelete, gitPath+"/"+credentials[0].ID, nil, ownerCookie, http.StatusOK)
	call(http.MethodDelete, gitPolicy+"/"+gitHost, nil,
		map[string]string{"Cookie": adminCookie["Cookie"], "Origin": adminCookie["Origin"], "If-Match": revision},
		http.StatusNoContent)

	call(http.MethodPost, "/api/projects", domain.Project{ID: projectID, Name: "Standalone project",
		Members: []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}, ownerCookie, http.StatusOK)
	storedProject, found := stores.Projects.Project(projectID)
	if !found || storedProject.OwnerID != owner.ID {
		t.Fatal("the project's owner was not persisted by the normal route")
	}
	call(http.MethodGet, "/api/projects/"+projectID, nil, viewerCookie, http.StatusOK)
	call(http.MethodGet, "/api/projects/"+projectID, nil, outsiderCookie, http.StatusForbidden)
	call(http.MethodGet, "/api/notifications", nil, ownerCookie, http.StatusNotImplemented)
	call(http.MethodPut, "/api/sandboxes", domain.SandboxProfile{
		ID: sandboxID, Name: "Native sandbox", ProjectID: projectID, Driver: domain.SandboxDriverNative,
	}, ownerCookie, http.StatusOK)
	const nodeID = "review"
	call(http.MethodPut, "/api/workflows", domain.WorkflowDefinition{
		ID: workflowID, Name: "Manual review", ProjectID: projectID, SandboxProfileID: sandboxID,
		Nodes: []domain.WorkflowNode{{ID: nodeID, Name: "Review", Type: "approval"}},
	}, ownerCookie, http.StatusOK)
	call(http.MethodGet, "/api/workflows/"+workflowID, nil, viewerCookie, http.StatusOK)
	call(http.MethodGet, "/api/workflows/"+workflowID, nil, outsiderCookie, http.StatusForbidden)

	t.Run("WorkflowDeletion", func(t *testing.T) {
		const deleteID = "standalone-workflow-to-delete"
		path := "/api/workflows/" + deleteID
		call(http.MethodPut, "/api/workflows", domain.WorkflowDefinition{
			ID: deleteID, Name: "Retired LOOP", ProjectID: projectID, SandboxProfileID: sandboxID,
			Nodes: []domain.WorkflowNode{{ID: nodeID, Name: "Review", Type: "approval"}},
		}, ownerCookie, http.StatusOK)
		call(http.MethodDelete, path, nil, viewerCookie, http.StatusForbidden)
		issue := domain.Issue{ID: deleteID, Title: "Bound issue", ProjectID: projectID, AssigneeUserID: owner.ID, WorkflowID: deleteID}
		if err := stores.Issues.PutIssue(issue); err != nil {
			t.Fatal(err)
		}
		call(http.MethodDelete, path, nil, ownerCookie, http.StatusConflict)
		if _, err := stores.Issues.PatchIssue(issue.ID, func(current *domain.Issue) error {
			current.Status = "closed"
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		call(http.MethodDelete, path, nil, ownerCookie, http.StatusNoContent)
		call(http.MethodGet, path, nil, ownerCookie, http.StatusNotFound)
	})

	var token struct {
		Token string `json:"token"`
	}
	tokenRequest := map[string]string{"name": "Fixture runner bootstrap"}
	decodeResponse(call(http.MethodPost, "/api/auth/tokens", tokenRequest, ownerCookie, http.StatusCreated), &token)
	if token.Token == "" {
		t.Fatal("token response is missing")
	}
	bearer := map[string]string{"Authorization": "Bearer " + token.Token}
	call(http.MethodPost, "/api/auth/tokens", tokenRequest, bearer, http.StatusUnauthorized)
	call(http.MethodGet, gitPath, nil, bearer, http.StatusForbidden)
	var runner struct {
		ID           string `json:"runnerId"`
		SessionToken string `json:"sessionToken"`
	}
	decodeResponse(call(http.MethodPost, "/runners/register", map[string]any{
		"name": "Standalone fixture runner", "version": "99.0.0", "nativeSandboxAvailable": true,
		"runtimes": []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}},
	}, bearer, http.StatusOK), &runner)
	if runner.ID == "" || runner.SessionToken == "" {
		t.Fatal("runner registration did not return a session")
	}
	call(http.MethodPost, "/runners/heartbeat", map[string]string{"status": domain.RunnerStatusOnline}, bearer, http.StatusUnauthorized)
	runnerSession := map[string]string{"X-Runner-ID": runner.ID, "Authorization": "Bearer " + runner.SessionToken}
	call(http.MethodPost, "/runners/heartbeat", map[string]any{
		"status": domain.RunnerStatusOnline,
		"runtimes": []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline},
			{Provider: "codex", Status: domain.RuntimeStatusOnline}},
	}, runnerSession, http.StatusOK)
	call(http.MethodPut, "/api/runners/"+runner.ID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, ownerCookie, http.StatusOK)
	t.Run("runner_defaults", func(t *testing.T) {
		const path = "/api/runners/default"
		projectPath := path + "?projectId=" + projectID
		type defaults struct {
			RunnerID          string                       `json:"runnerId"`
			PersonalRunnerID  string                       `json:"personalRunnerId"`
			ProjectRunnerID   string                       `json:"projectRunnerId"`
			ProjectRunnerMode string                       `json:"projectRunnerMode"`
			PlatformRunner    *domain.PlatformRunnerStatus `json:"platformRunner"`
		}
		read := func(path string, headers map[string]string) defaults {
			t.Helper()
			var out defaults
			decodeResponse(call(http.MethodGet, path, nil, headers, http.StatusOK), &out)
			return out
		}
		machine := map[string]string{"runnerId": runner.ID}
		call(http.MethodPut, path, machine, ownerCookie, http.StatusOK)
		if got := read(projectPath, ownerCookie); got.RunnerID != runner.ID || got.PersonalRunnerID != runner.ID ||
			got.ProjectRunnerID != "" || got.PlatformRunner != nil {
			t.Fatalf("project fallback should be the owner's shared Runner without platform state: %+v", got)
		}
		call(http.MethodGet, projectPath, nil, outsiderCookie, http.StatusForbidden)
		call(http.MethodPut, projectPath, machine, viewerCookie, http.StatusForbidden)
		call(http.MethodPut, projectPath, map[string]string{"mode": domain.RunnerSelectionModePlatform}, ownerCookie, http.StatusNotImplemented)
		call(http.MethodPut, projectPath, machine, ownerCookie, http.StatusOK)
		if got := read(projectPath, ownerCookie); got.ProjectRunnerID != runner.ID || got.RunnerID != runner.ID {
			t.Fatalf("project default was not stored in MongoDB: %+v", got)
		}
		if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") != "" {
			server := httptest.NewServer(router)
			t.Cleanup(server.Close)
			_, cookie, found := strings.Cut(ownerCookie["Cookie"], "=")
			if !found || cookie == "" {
				t.Fatal("fixture did not issue a browser session cookie")
			}
			browser := exec.CommandContext(ctx, "node", "../../e2e/mantis/mongodb-runner-default.mjs")
			browser.Env = append(os.Environ(), "MANTIS_TEST_EXECUTION_URL="+server.URL, "MANTIS_TEST_EXECUTION_PROJECT="+projectID,
				"MANTIS_TEST_EXECUTION_OWNER="+cookie)
			output, err := browser.CombinedOutput()
			if err != nil {
				t.Fatalf("fixed Runner default browser acceptance: %v\n%s", err, output)
			}
			t.Logf("Chromium Runner preference: %s", strings.TrimSpace(string(output)))
		}
		if got := read(projectPath, viewerCookie); got.RunnerID != "" || got.ProjectRunnerID != "" || got.PersonalRunnerID != "" {
			t.Fatalf("viewer read another user's preference: %+v", got)
		}
		call(http.MethodPut, projectPath, map[string]string{"mode": domain.RunnerSelectionModeAuto}, ownerCookie, http.StatusOK)
		if got := read(projectPath, ownerCookie); got.ProjectRunnerMode != domain.RunnerSelectionModeAuto || got.RunnerID != "" {
			t.Fatalf("automatic project default should not pin a machine: %+v", got)
		}
		call(http.MethodPut, projectPath, map[string]string{"runnerId": ""}, ownerCookie, http.StatusOK)
		call(http.MethodPut, "/api/runners/"+runner.ID+"/shared-projects", map[string][]string{"projectIds": {}}, ownerCookie, http.StatusOK)
		if got := read(projectPath, ownerCookie); got.RunnerID != "" || got.ProjectRunnerID != "" {
			t.Fatalf("unshared personal Runner remained selectable in the project: %+v", got)
		}
		call(http.MethodPut, "/api/runners/"+runner.ID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, ownerCookie, http.StatusOK)
		call(http.MethodPut, path, map[string]string{"runnerId": ""}, ownerCookie, http.StatusOK)
	})
	t.Run("runner_maintenance_route", func(t *testing.T) {
		path := "/api/runners/" + runner.ID + "/maintenance"
		call(http.MethodGet, path, nil, viewerCookie, http.StatusForbidden)
		call(http.MethodPost, path, nil, outsiderCookie, http.StatusForbidden)
		call(http.MethodPost, path+"?provider=terminal&status=1", nil, ownerCookie, http.StatusConflict)
	})
	t.Run("runner_model_catalog", func(t *testing.T) {
		path := "/api/runners/" + runner.ID + "/models"
		body := map[string]any{"provider": "codex", "models": []domain.CLIModel{{ID: "fixture-owner-model"}}}
		call(http.MethodPut, path, body, viewerCookie, http.StatusForbidden)
		var saved domain.Runner
		decodeResponse(call(http.MethodPut, path, body, ownerCookie, http.StatusOK), &saved)
		if models := saved.LoginModels["codex"]; len(models) != 1 || models[0].ID != "fixture-owner-model" {
			t.Fatalf("wrong selected account model catalog: %+v", models)
		}
		probe := map[string]any{"provider": "codex", "useSaved": true}
		call(http.MethodPost, path+"/probe", probe, viewerCookie, http.StatusForbidden)
		var result cliModelProbeResult
		decodeResponse(call(http.MethodPost, path+"/probe", probe, ownerCookie, http.StatusOK), &result)
		if result.Source != "saved" || len(result.Models) != 1 || result.Models[0].ID != "fixture-owner-model" {
			t.Fatalf("saved model catalog was not discoverable: %+v", result)
		}
		runtimeOptions := map[string]string{"runnerId": runner.ID, "provider": "codex", "authMode": domain.RuntimeAuthPersonal}
		call(http.MethodPut, "/api/runners/runtimes", runtimeOptions, ownerCookie, http.StatusOK)
		call(http.MethodPut, path, body, ownerCookie, http.StatusConflict)
		call(http.MethodPost, path+"/probe", probe, ownerCookie, http.StatusConflict)
		runtimeOptions["authMode"] = domain.RuntimeAuthLocal
		call(http.MethodPut, "/api/runners/runtimes", runtimeOptions, ownerCookie, http.StatusOK)
		body["models"] = []domain.CLIModel{}
		decodeResponse(call(http.MethodPut, path, body, ownerCookie, http.StatusOK), &saved)
		current, found := stores.Runners.Runner(runner.ID)
		if !found || len(current.LoginModels["codex"]) != 0 {
			t.Fatalf("empty catalog did not remove the selected provider's override: %+v", current.LoginModels)
		}
	})

	dispatch := map[string]string{"workflowId": workflowID, "projectId": projectID, "dispatchKey": "fixed-http-review", "runnerId": runner.ID}
	call(http.MethodPost, "/api/runs/dispatch", dispatch, viewerCookie, http.StatusForbidden)
	workflow, found := stores.Workflows.Workflow(workflowID)
	if !found || workflow.Revision <= 0 {
		t.Fatal("fixture workflow does not have a catalog revision")
	}
	workflow.Name = "Manual review after an edit"
	editWorkflow = func() error {
		_, err := stores.Workflows.SaveWorkflow(workflow)
		return err
	}
	countWorkflowReads.Store(true)
	call(http.MethodPost, "/api/runs/dispatch", dispatch, ownerCookie, http.StatusConflict)
	countWorkflowReads.Store(false)
	if editErr != nil || editWorkflow != nil {
		t.Fatalf("fixture did not edit the workflow after authorization read: %v", editErr)
	}
	if _, err := stores.Runs.RunForDispatch(projectID, dispatch["dispatchKey"], ""); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("dispatch acknowledged a stale workflow revision: %v", err)
	}
	workflowReads.Store(0)
	var run domain.Run
	countWorkflowReads.Store(true)
	decodeResponse(call(http.MethodPost, "/api/runs/dispatch", dispatch, ownerCookie, http.StatusCreated), &run)
	countWorkflowReads.Store(false)
	if reads := workflowReads.Load(); reads != 2 {
		t.Fatalf("dispatch made %d workflow reads, want the authorized read and the transaction fence", reads)
	}
	if run.ID == "" {
		t.Fatal("dispatch did not create an execution run")
	}
	runPath := "/api/runs/" + run.ID
	ticker := time.NewTicker(30 * time.Millisecond)
	defer ticker.Stop()
	reviewContext, stopReview := context.WithTimeout(ctx, 8*time.Second)
	defer stopReview()
	for {
		state, err := stores.Runs.RunWithNodes(run.ID)
		if err != nil {
			t.Fatal(err)
		}
		if node := state.Nodes[nodeID]; node != nil && node.Status == "waiting_approval" {
			break
		}
		select {
		case <-reviewContext.Done():
			t.Fatalf("worker did not reach review (run status %q)", state.Status)
		case <-ticker.C:
		}
	}
	call(http.MethodGet, runPath, nil, viewerCookie, http.StatusOK)
	call(http.MethodGet, runPath, nil, outsiderCookie, http.StatusForbidden)
	call(http.MethodGet, runPath+"/stream", nil, outsiderCookie, http.StatusForbidden)
	var workspaceStatus domain.WorkspaceRestoreStatus
	decodeResponse(call(http.MethodGet, runPath+"/workspace/restore", nil, viewerCookie, http.StatusOK), &workspaceStatus)
	if workspaceStatus.Status != "ready" {
		t.Fatalf("workspace state was not read from its stored run: %+v", workspaceStatus)
	}
	call(http.MethodGet, runPath+"/workspace/restore", nil, outsiderCookie, http.StatusForbidden)
	call(http.MethodGet, "/api/runs/unknown/workspace/restore", nil, ownerCookie, http.StatusNotFound)
	call(http.MethodPost, runPath+"/workspace/restore", nil, viewerCookie, http.StatusForbidden)
	call(http.MethodPost, runPath+"/workspace/preparation", nil, viewerCookie, http.StatusForbidden)
	call(http.MethodGet, runPath+"/workspace/file?path=report.txt", nil, outsiderCookie, http.StatusForbidden)
	call(http.MethodGet, runPath+"/workspace/tree", nil, outsiderCookie, http.StatusForbidden)
	workspace := &runsHandlers{deps: &deps{fixedExecution: true, projectAccess: stores.Projects, accountStore: stores.Accounts}}
	assertWorkspaceOwnerAccess := func(actor domain.User, want int) {
		t.Helper()
		c, _ := workbenchContext(actor, http.MethodPost, runPath+"/workspace/restore", bytes.NewBuffer(nil))
		if _, status, _ := workspace.workspaceOwnerAccess(c.Request, run); status != want {
			t.Fatalf("workspace permission for %q = %d, want %d", actor.LoginName, status, want)
		}
	}
	assertWorkspaceOwnerAccess(owner, 0)
	assertWorkspaceOwnerAccess(viewer, http.StatusForbidden)
	setViewerRole := func(role string) {
		t.Helper()
		project, found := stores.Projects.Project(projectID)
		if !found {
			t.Fatal("missing fixture project")
		}
		project.Members = []domain.ProjectMember{{UserID: viewer.ID, Role: role}}
		if err := stores.Projects.PutProject(project); err != nil {
			t.Fatal(err)
		}
	}
	setViewerRole(domain.ProjectRoleMember)
	assertWorkspaceOwnerAccess(viewer, 0)
	setViewerRole(domain.ProjectRoleViewer)
	assertWorkspaceOwnerAccess(viewer, http.StatusForbidden)
	streamServer := httptest.NewServer(router)
	defer streamServer.Close()
	streamContext, cancelStream := context.WithTimeout(ctx, 3*time.Second)
	defer cancelStream()
	streamRequest, err := http.NewRequestWithContext(streamContext, http.MethodGet, streamServer.URL+runPath+"/stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	streamRequest.Header.Set("Cookie", viewerCookie["Cookie"])
	streamResponse, err := streamServer.Client().Do(streamRequest)
	if err != nil {
		t.Fatal(err)
	}
	streamReader := bufio.NewReader(streamResponse.Body)
	_, firstEventErr := streamReader.ReadString('\n')
	eventType, eventTypeErr := streamReader.ReadString('\n')
	_ = streamResponse.Body.Close()
	if streamResponse.StatusCode != http.StatusOK || streamResponse.Header.Get("Content-Type") != "text/event-stream" ||
		firstEventErr != nil || eventTypeErr != nil || eventType != "event: run\n" {
		t.Fatalf("viewer did not receive the run stream: status=%d error=%v, %v", streamResponse.StatusCode, firstEventErr, eventTypeErr)
	}
	decision := domain.HumanDecision{NodeID: nodeID, Context: "approved through production HTTP router"}
	call(http.MethodPost, runPath+"/approve", decision, viewerCookie, http.StatusForbidden)
	call(http.MethodPost, runPath+"/approve", decision, ownerCookie, http.StatusOK)
	state, err := stores.Runs.RunWithNodes(run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if node := state.Nodes[nodeID]; node == nil || node.Approval == nil || node.Approval.UserID != owner.ID {
		t.Fatal("the browser approval receipt is missing from the execution database")
	}
	var summaries []domain.Run
	decodeResponse(call(http.MethodGet, "/api/runs?projectId="+projectID, nil, viewerCookie, http.StatusOK), &summaries)
	if len(summaries) != 1 || summaries[0].ID != run.ID {
		t.Fatal("the project run listing omitted its dispatch or included a denied dispatch")
	}
	t.Run("dispatch_target_preflight", func(t *testing.T) {
		const path = "/api/runs/dispatch"
		current, found := stores.Runners.Runner(runner.ID)
		if !found || current.Status != domain.RunnerStatusOnline || current.SessionExpiresAt == nil {
			t.Fatal("fixture Runner must have an online session")
		}
		t.Cleanup(func() {
			if err := stores.Runners.SetRunnerSharedProjects(current.ID, owner.ID, current.SharedProjectIDs); err != nil {
				t.Error("restore fixture Runner share:", err)
			}
			if err := stores.Runners.RunnerHeartbeat(current.ID, current.Runtimes, current.RunnerVersion,
				current.NativeSandboxAvailable, time.Now(), *current.SessionExpiresAt); err != nil {
				t.Error("restore fixture Runner presence:", err)
			}
		})
		if err := stores.Runners.MarkRunnerOffline(runner.ID, time.Now()); err != nil {
			t.Fatal(err)
		}
		var replay domain.Run
		decodeResponse(call(http.MethodPost, path, dispatch, ownerCookie, http.StatusCreated), &replay)
		if replay.ID != run.ID {
			t.Fatalf("replay with an offline Runner returned %q, want %q", replay.ID, run.ID)
		}
		fresh := map[string]string{"workflowId": workflowID, "projectId": projectID,
			"dispatchKey": "fixed-http-target-preflight", "runnerId": runner.ID}
		assertTargetCode := func(status int, code string) {
			t.Helper()
			var response struct {
				Code string `json:"code"`
			}
			decodeResponse(call(http.MethodPost, path, fresh, ownerCookie, status), &response)
			if response.Code != code {
				t.Fatalf("target preflight returned code %q, want %q", response.Code, code)
			}
		}
		assertTargetCode(http.StatusConflict, "runner_offline")
		if err := stores.Runners.SetRunnerSharedProjects(runner.ID, owner.ID, nil); err != nil {
			t.Fatal(err)
		}
		assertTargetCode(http.StatusForbidden, "runner_denied")
		fresh["runnerId"] = "missing-preflight-runner"
		assertTargetCode(http.StatusForbidden, "runner_denied")
	})
	t.Run("workflow_metrics", func(t *testing.T) {
		const path = "/api/workflow-metrics"
		call(http.MethodGet, path, nil, nil, http.StatusUnauthorized)
		call(http.MethodGet, path+"?projectId="+projectID, nil, outsiderCookie, http.StatusForbidden)
		read := func(headers map[string]string, query string) map[string]domain.WorkflowMetrics {
			t.Helper()
			var rows []domain.WorkflowMetrics
			decodeResponse(call(http.MethodGet, path+query, nil, headers, http.StatusOK), &rows)
			result := make(map[string]domain.WorkflowMetrics, len(rows))
			for _, row := range rows {
				result[row.WorkflowID] = row
			}
			return result
		}
		for _, query := range []string{"", "?projectId=" + projectID} {
			m := read(viewerCookie, query)[workflowID]
			if m.TotalRuns != 1 || len(m.RecentRuns) != 1 || m.RecentRuns[0].ID != run.ID ||
				len(m.NodeMetrics) != 1 || m.NodeMetrics[0].NodeID != nodeID || m.NodeMetrics[0].Name != "Review" {
				t.Fatalf("review metrics for %q: %+v", query, m)
			}
		}
		if _, exposed := read(outsiderCookie, "")[workflowID]; exposed {
			t.Fatal("a private workflow leaked to a nonmember")
		}
		workflow, found := stores.Workflows.Workflow(workflowID)
		if !found {
			t.Fatal("review workflow is missing")
		}
		workflow.Shared, workflow.AutoSelectSandbox = true, true
		workflow.SandboxProfileID = ""
		if err := stores.Workflows.PutWorkflow(workflow); err != nil {
			t.Fatal(err)
		}
		m, visible := read(outsiderCookie, "")[workflowID]
		if !visible || m.TotalRuns != 0 || len(m.RecentRuns) != 0 || m.LastRunAt != nil {
			t.Fatalf("shared workflow exposed another project's history: %+v", m)
		}
		if err := stores.Workflows.DeleteWorkflow(workflowID); err != nil {
			t.Fatal(err)
		}
		if m := read(viewerCookie, "")[workflowID]; m.TotalRuns != 1 || len(m.RecentRuns) != 1 || m.RecentRuns[0].ID != run.ID {
			t.Fatalf("deleted workflow lost its project history: %+v", m)
		}
		workflow.ID = "metrics-damaged-workflow"
		if err := stores.Workflows.PutWorkflow(workflow); err != nil {
			t.Fatal(err)
		}
		filter := bson.D{{Key: "_id.workflow_id", Value: workflow.ID}}
		damage := bson.D{{Key: "$set", Value: bson.D{{Key: "payload", Value: []byte("invalid definition")}}}}
		if result, err := db.Collection("execution_workflows").UpdateOne(ctx, filter, damage); err != nil || result.ModifiedCount != 1 {
			t.Fatalf("damage fixture catalog: %v", err)
		}
		call(http.MethodGet, path, nil, viewerCookie, http.StatusServiceUnavailable)
	})

}
