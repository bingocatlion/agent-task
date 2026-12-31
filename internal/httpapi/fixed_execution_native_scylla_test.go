// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

type nativeHTTPRunnerStore struct {
	*scylladb.RunnersRepo
	*scylladb.RunnerTasksRepo
}

type nativeDispatchSnapshotProjects struct {
	*scylladb.ProjectsRepo
	afterSnapshot       atomic.Pointer[func() error]
	membershipReads     atomic.Int64
	membershipReadFails atomic.Bool
	settingsReadFails   atomic.Bool
}

func (p *nativeDispatchSnapshotProjects) ReadDispatchProject(ctx context.Context, id string) (*scylladb.DispatchProjectSnapshot, error) {
	snapshot, err := p.ProjectsRepo.ReadDispatchProject(ctx, id)
	if err != nil || snapshot == nil {
		return snapshot, err
	}
	if change := p.afterSnapshot.Swap(nil); change != nil {
		if err := (*change)(); err != nil {
			return nil, err
		}
	}
	return snapshot, nil
}

func (p *nativeDispatchSnapshotProjects) ProjectMembership(id string) (domain.Project, bool, error) {
	p.membershipReads.Add(1)
	if p.membershipReadFails.Swap(false) {
		return domain.Project{}, false, context.DeadlineExceeded
	}
	return p.ProjectsRepo.ProjectMembership(id)
}

func (p *nativeDispatchSnapshotProjects) ReadProject(ctx context.Context, id string) (domain.Project, bool, error) {
	if p.settingsReadFails.Swap(false) {
		return domain.Project{}, false, context.DeadlineExceeded
	}
	return p.ProjectsRepo.ReadProject(ctx, id)
}

type nativeDispatchWorkflowCatalog struct {
	*scylladb.WorkflowsRepo
	readFails  atomic.Bool
	beforeRead atomic.Pointer[func(context.Context)]
}

func (catalog *nativeDispatchWorkflowCatalog) WorkflowContext(ctx context.Context, id string) (domain.WorkflowDefinition, bool, error) {
	if beforeRead := catalog.beforeRead.Swap(nil); beforeRead != nil {
		(*beforeRead)(ctx)
	}
	if catalog.readFails.Swap(false) {
		return domain.WorkflowDefinition{}, false, context.DeadlineExceeded
	}
	return catalog.WorkflowsRepo.WorkflowContext(ctx, id)
}

type nativeDispatchSandboxCatalog struct {
	*scylladb.SandboxRepo
	readFails atomic.Bool
}

func (catalog *nativeDispatchSandboxCatalog) LookupWorkflowSandbox(ctx context.Context, id string) (domain.SandboxProfile, bool, error) {
	if catalog.readFails.Swap(false) {
		return domain.SandboxProfile{}, false, context.DeadlineExceeded
	}
	return catalog.SandboxRepo.LookupWorkflowSandbox(ctx, id)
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
	dispatchProjects := &nativeDispatchSnapshotProjects{ProjectsRepo: projects}
	dispatchWorkflows := &nativeDispatchWorkflowCatalog{WorkflowsRepo: workflows}
	dispatchSandboxes := &nativeDispatchSandboxCatalog{SandboxRepo: sandboxes}
	router, background, err := NewScyllaExecutionServer(ctx, ExecutionHTTPStorage{
		Runs: httpRuns, Projects: dispatchProjects, Accounts: accounts, Tokens: tokens, Workflows: dispatchWorkflows, Issues: issues, IssueClosure: issueClosure,
		Repositories: repositories, ProjectCredentials: credentials, Assets: assets, Sandboxes: dispatchSandboxes,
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
		"name": "native-http-fixture", "os": "darwin", "arch": "arm64", "version": domain.RunnerVersionBoundScriptCancellation,
		"nativeSandboxAvailable": true, "runtimes": []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}},
	}, map[string]string{"Authorization": "Bearer " + bind.Code}, http.StatusOK, &machine)
	request(http.MethodPut, "/api/runners/"+machine.RunnerID+"/shared-projects", map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
	t.Run("runner_defaults", func(t *testing.T) {
		const personal = "/api/runners/default"
		const project = personal + "?projectId=" + projectID
		selection := map[string]string{"runnerId": machine.RunnerID}
		request(http.MethodPut, personal, selection, owner, http.StatusOK, nil)
		request(http.MethodPut, personal, selection, member, http.StatusForbidden, nil)
		request(http.MethodPut, project, selection, viewer, http.StatusForbidden, nil)
		request(http.MethodGet, project, nil, outsider, http.StatusForbidden, nil)
		request(http.MethodPut, project, selection, hub, http.StatusOK, nil)
		assertDefault := func(path string, headers map[string]string, runnerID, projectMode string) {
			t.Helper()
			var defaults struct {
				RunnerID    string `json:"runnerId"`
				ProjectMode string `json:"projectRunnerMode"`
				AutoEnabled bool   `json:"runnerAutoAssignmentEnabled"`
			}
			request(http.MethodGet, path, nil, headers, http.StatusOK, &defaults)
			if defaults.RunnerID != runnerID || defaults.ProjectMode != projectMode || !defaults.AutoEnabled {
				t.Fatalf("GET %s returned %+v, want Runner %q and mode %q", path, defaults, runnerID, projectMode)
			}
		}
		assertDefault(personal, owner, machine.RunnerID, "")
		assertDefault(project, hub, machine.RunnerID, "")
		assertDefault(project, viewer, "", "")
		sharePath := "/api/runners/" + machine.RunnerID + "/shared-projects"
		request(http.MethodPut, sharePath, map[string][]string{"projectIds": {}}, owner, http.StatusOK, nil)
		assertDefault(project, hub, "", "")
		assertDefault(personal, owner, machine.RunnerID, "")
		request(http.MethodPut, project, selection, hub, http.StatusForbidden, nil)
		request(http.MethodPut, project, map[string]string{"mode": domain.RunnerSelectionModePlatform}, hub, http.StatusNotImplemented, nil)
		request(http.MethodPut, project, map[string]string{"mode": domain.RunnerSelectionModeAuto}, hub, http.StatusOK, nil)
		assertDefault(project, hub, "", domain.RunnerSelectionModeAuto)
		request(http.MethodPut, project, map[string]string{"runnerId": ""}, hub, http.StatusOK, nil)
		assertDefault(project, hub, "", "")
		request(http.MethodPut, sharePath, map[string][]string{"projectIds": {projectID}}, owner, http.StatusOK, nil)
	})
	runnerHeaders := map[string]string{"Authorization": "Bearer " + machine.SessionToken}
	const dispatchPath = "/api/runs/dispatch"
	for _, tc := range []struct {
		key        string
		auto, held bool
	}{
		{"fixed-queued", false, false}, {"fixed-held", false, true},
		{"auto-unassigned", true, false}, {"auto-held", true, true},
	} {
		key := "native-cancel-" + tc.key
		payload := map[string]string{"workflowId": workflowID, "projectId": projectID, "dispatchKey": key}
		if tc.auto {
			payload["assignment"] = "auto"
		} else {
			payload["runnerId"] = machine.RunnerID
		}
		if tc.key == "auto-unassigned" || tc.key == "fixed-queued" {
			fault := &dispatchWorkflows.readFails
			if tc.auto {
				fault = &dispatchProjects.settingsReadFails
			}
			fault.Store(true)
			var response struct{ Code string }
			request(http.MethodPost, dispatchPath, payload, hub, http.StatusServiceUnavailable, &response)
			if response.Code != "dispatch_association_unavailable" || fault.Load() {
				t.Fatalf("%s did not report its dependency read failure: %+v", key, response)
			}
			request(http.MethodGet, "/api/runs/by-dispatch-key/"+key+"?projectId="+projectID, nil, member, http.StatusNotFound, nil)
		}
		if tc.key == "fixed-queued" {
			dispatchSandboxes.readFails.Store(true)
			var response struct{ Code string }
			request(http.MethodPost, dispatchPath, payload, hub, http.StatusServiceUnavailable, &response)
			if response.Code != "dispatch_association_unavailable" || dispatchSandboxes.readFails.Load() {
				t.Fatalf("fixed dispatch ignored the sandbox read failure: %+v", response)
			}
			request(http.MethodGet, "/api/runs/by-dispatch-key/"+key+"?projectId="+projectID, nil, member, http.StatusNotFound, nil)
		}
		var queued domain.Run
		request(http.MethodPost, dispatchPath, payload, hub, http.StatusCreated, &queued)
		if tc.held {
			if _, err := admission.PromoteNativeRunner(ctx, machine.RunnerID); err != nil {
				t.Fatal(err)
			}
		}
		before, found, err := runs.ReadFixedRunAdmission(ctx, queued.ID)
		if err != nil || !found || tc.held != (before.State == scylladb.FixedAdmissionHeld) ||
			(tc.auto && !tc.held) != (before.RunnerID == "") {
			t.Fatalf("%s precondition: state=%q runner=%q err=%v", key, before.State, before.RunnerID, err)
		}
		path := "/api/runs/" + queued.ID + "/cancel"
		controlPath := "/api/runs/" + queued.ID + "/control"
		var writerControl, viewerControl struct {
			AllowedActions []string
		}
		request(http.MethodGet, controlPath, nil, member, http.StatusOK, &writerControl)
		request(http.MethodGet, controlPath, nil, viewer, http.StatusOK, &viewerControl)
		if !slices.Contains(writerControl.AllowedActions, "runs_cancel") || slices.Contains(viewerControl.AllowedActions, "runs_cancel") {
			t.Fatalf("%s cancellation control disagrees with project permissions", key)
		}
		request(http.MethodPost, path, nil, nil, http.StatusUnauthorized, nil)
		request(http.MethodPost, path, nil, viewer, http.StatusForbidden, nil)
		request(http.MethodPost, path+"?projectId="+otherID, map[string]string{"projectId": otherID}, outsider, http.StatusForbidden, nil)
		if err := actions.Cancel(ctx, queued.ID, otherID); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
			t.Fatalf("%s accepted a different project: %v", key, err)
		}
		writer, retry := member, owner
		if tc.auto {
			writer, retry = owner, hub
		}
		if tc.key == "fixed-queued" && os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") != "" {
			verifyFixedExecutionBrowserControls(t, ctx, server.URL, "queued-cancel", projectID, queued.ID,
				map[string]string{"OWNER": member["Cookie"], "VIEWER": viewer["Cookie"]})
		}
		var ack struct{ OK bool }
		request(http.MethodPost, path, nil, writer, http.StatusOK, &ack)
		after, found, err := runs.ReadFixedRunAdmission(ctx, queued.ID)
		if !ack.OK || err != nil || !found || after.Run.Status != "cancelled" || after.Run.Generation != 0 ||
			after.RunnerID != before.RunnerID || tc.auto && !tc.held && after.Ticket.RunID != "" {
			t.Fatalf("%s cancellation: ack=%t state=%q status=%q err=%v", key, ack.OK, after.State, after.Run.Status, err)
		}
		request(http.MethodPost, path, nil, retry, http.StatusOK, nil)
		// Embedding domain.Run would promote Run.UnmarshalJSON and discard
		// the separate dispatchSettled field in this HTTP response.
		var lookup struct {
			ID       string `json:"id"`
			Status   string `json:"status"`
			Revision int    `json:"revision"`
			Settled  bool   `json:"dispatchSettled"`
		}
		request(http.MethodGet, "/api/runs/by-dispatch-key/"+key+"?projectId="+projectID, nil, viewer, http.StatusOK, &lookup)
		if !lookup.Settled || lookup.ID != queued.ID || lookup.Status != "cancelled" || lookup.Revision != after.Run.Revision {
			t.Fatalf("%s lookup after retry: status=%q settled=%t revision=%d", key, lookup.Status, lookup.Settled, lookup.Revision)
		}
		var replay domain.Run
		var readCanceled chan struct{}
		if tc.key == "fixed-queued" {
			readCanceled = make(chan struct{})
			waitForReplay := func(readCtx context.Context) {
				<-readCtx.Done()
				close(readCanceled)
			}
			dispatchWorkflows.beforeRead.Store(&waitForReplay)
		}
		request(http.MethodPost, dispatchPath, payload, hub, http.StatusCreated, &replay)
		if replay.ID != queued.ID || replay.Status != "cancelled" || replay.Revision != lookup.Revision {
			t.Fatalf("%s dispatch replay changed the cancelled run", key)
		}
		if readCanceled != nil {
			select {
			case <-readCanceled:
			case <-time.After(2 * time.Second):
				t.Fatal("dispatch replay did not cancel the overlapping workflow read")
			}
		}
	}
	currentProject := func() domain.Project {
		t.Helper()
		project, found := projects.Project(projectID)
		if !found {
			t.Fatal("missing the test project")
		}
		return project
	}
	membership := currentProject().Members
	for _, tc := range []struct {
		key, code string
		status    int
		change    func(*domain.Project)
	}{
		{"settings-changed-after-snapshot", "dispatch_project_changed", http.StatusConflict, func(p *domain.Project) {
			p.Description = "changed after the dispatch snapshot"
		}},
		{"member-revoked-after-snapshot", "dispatch_project_denied", http.StatusForbidden, func(p *domain.Project) {
			p.Members = slices.DeleteFunc(p.Members, func(m domain.ProjectMember) bool { return m.UserID == memberID })
		}},
	} {
		change := func() error {
			project, found := projects.Project(projectID)
			if !found {
				return errors.New("missing project during snapshot fixture update")
			}
			tc.change(&project)
			return projects.PutProject(project)
		}
		dispatchProjects.afterSnapshot.Store(&change)
		var failure struct{ Code string }
		request(http.MethodPost, dispatchPath, map[string]string{"workflowId": workflowID, "projectId": projectID,
			"runnerId": machine.RunnerID, "dispatchKey": tc.key}, member, tc.status, &failure)
		if failure.Code != tc.code || dispatchProjects.afterSnapshot.Load() != nil {
			t.Fatalf("%s did not reject the changed project snapshot: %+v", tc.key, failure)
		}
		id, err := scylladb.RunIDForDispatch(projectID, tc.key)
		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := runs.ReadFixedRunAdmission(ctx, id); err != nil || found {
			t.Fatalf("%s created a run after the snapshot changed: found=%t err=%v", tc.key, found, err)
		}
		request(http.MethodGet, "/api/runs/by-dispatch-key/"+tc.key+"?projectId="+projectID, nil, owner, http.StatusNotFound, nil)
	}
	restored := currentProject()
	restored.Members = membership
	if err := projects.PutProject(restored); err != nil {
		t.Fatal(err)
	}
	const key = "native-http-linked-run"
	byKey := "/api/runs/by-dispatch-key/" + key + "?projectId=" + projectID
	dispatch := map[string]string{"workflowId": workflowID, "projectId": projectID, "runnerId": machine.RunnerID, "dispatchKey": key, "input": "hub input"}
	request(http.MethodPost, dispatchPath, dispatch, nil, http.StatusUnauthorized, nil)
	request(http.MethodPost, dispatchPath, dispatch, viewer, http.StatusForbidden, nil)
	request(http.MethodPost, dispatchPath, dispatch, outsider, http.StatusForbidden, nil)
	readUnavailable := func() error { return context.DeadlineExceeded }
	dispatchProjects.afterSnapshot.Store(&readUnavailable)
	var unavailable struct{ Error, Code string }
	request(http.MethodPost, dispatchPath, dispatch, hub, http.StatusServiceUnavailable, &unavailable)
	if unavailable.Code != "dispatch_association_unavailable" || unavailable.Error != "dispatch association unavailable" ||
		dispatchProjects.afterSnapshot.Load() != nil {
		t.Fatalf("project read failure did not return the storage refusal: %+v", unavailable)
	}
	expectedRunID, err := scylladb.RunIDForDispatch(projectID, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := runs.ReadFixedRunAdmission(ctx, expectedRunID); err != nil || found {
		t.Fatalf("unavailable project read created a dispatch: found=%t err=%v", found, err)
	}
	dispatchProjects.membershipReadFails.Store(true)
	var lookupUnavailable struct{ Error, Code string }
	request(http.MethodGet, byKey, nil, viewer, http.StatusServiceUnavailable, &lookupUnavailable)
	if lookupUnavailable != unavailable || dispatchProjects.membershipReadFails.Load() {
		t.Fatalf("lookup did not surface the project read failure: %+v", lookupUnavailable)
	}
	readsBeforeLookup := dispatchProjects.membershipReads.Load()
	request(http.MethodGet, byKey, nil, member, http.StatusNotFound, nil)
	if got := dispatchProjects.membershipReads.Load() - readsBeforeLookup; got != 1 {
		t.Fatalf("dispatch lookup read project membership %d times, want one", got)
	}
	var run domain.Run
	request(http.MethodPost, dispatchPath, dispatch, hub, http.StatusCreated, &run)
	if run.ID != expectedRunID || run.ExecutionContext.ResponsibleUserID != memberID || run.Status != "queued" {
		t.Fatalf("unexpected dispatch receipt: id=%s status=%s actor=%d", run.ID, run.Status, run.ExecutionContext.ResponsibleUserID)
	}
	archivedAt := time.Now().UTC()
	if err := projects.SetProjectArchived(projectID, &archivedAt, ownerID); err != nil {
		t.Fatal(err)
	}
	var archivedReplay domain.Run
	request(http.MethodPost, dispatchPath, dispatch, hub, http.StatusCreated, &archivedReplay)
	if archivedReplay.ID != run.ID {
		t.Fatalf("archived dispatch replay returned %q, want %q", archivedReplay.ID, run.ID)
	}
	request(http.MethodPost, dispatchPath, map[string]string{"workflowId": workflowID, "projectId": projectID,
		"runnerId": machine.RunnerID, "dispatchKey": "archived-project-no-new-run"}, member, http.StatusForbidden, nil)
	if err := projects.SetProjectArchived(projectID, nil, ownerID); err != nil {
		t.Fatal(err)
	}
	request(http.MethodGet, byKey, nil, outsider, http.StatusForbidden, nil)
	sealPath := "/api/runs/dispatch/" + key + "/seal?projectId=" + projectID
	request(http.MethodPost, sealPath, nil, viewer, http.StatusForbidden, nil)
	runPath := "/api/runs/" + run.ID
	dispatchProjects.membershipReadFails.Store(true)
	var runUnavailable struct{ Code string }
	request(http.MethodGet, runPath, nil, viewer, http.StatusServiceUnavailable, &runUnavailable)
	if runUnavailable.Code != "run_access_unavailable" || dispatchProjects.membershipReadFails.Load() {
		t.Fatalf("run read did not report the membership dependency failure: %+v", runUnavailable)
	}
	request(http.MethodGet, runPath, nil, viewer, http.StatusOK, nil)
	request(http.MethodGet, runPath, nil, outsider, http.StatusForbidden, nil)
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
	var acquiredControl struct{ AllowedActions []string }
	request(http.MethodGet, runPath+"/control", nil, owner, http.StatusOK, &acquiredControl)
	if !slices.Contains(acquiredControl.AllowedActions, "runs_cancel") {
		t.Fatal("run controls did not advertise cancellation while the Worker held the first lease")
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
	request(http.MethodPost, runPath+"/cancel", nil, member, http.StatusConflict, nil)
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

	t.Run("workflow_metrics", func(t *testing.T) {
		const path = "/api/workflow-metrics"
		const shared = "shared-metrics"
		def := domain.WorkflowDefinition{ID: shared, Name: "Shared report", ProjectID: projectID, Shared: true, AutoSelectSandbox: true,
			Nodes: []domain.WorkflowNode{{ID: "gate", Name: "Gate", Type: "approval"}}}
		if err := workflows.PutWorkflow(def); err != nil {
			t.Fatal(err)
		}
		seed := func(project string, user int64, tokens int64) string {
			t.Helper()
			proposal := domain.Run{WorkflowID: shared, WorkflowSnapshot: def, Status: "running",
				ExecutionContext: domain.TelemetryContext{ProjectID: project, ResponsibleUserID: user, ExecutionRunnerID: machine.RunnerID, ExecutionMode: domain.ExecutionModeRunner, ExecutionPinned: true},
				Usage:            domain.TokenUsage{TotalTokens: tokens}, Nodes: map[string]*domain.NodeRun{"gate": {NodeID: "gate", Status: "pending"}}}
			saved, created, err := runs.CreateDispatchedRunContext(ctx, proposal, runstore.Dispatch{ProjectID: project, DispatchKey: "metrics-" + project, Fingerprint: strings.Repeat("e", 64)})
			if err != nil || !created {
				t.Fatalf("seed metrics: created=%v err=%v", created, err)
			}
			return saved.ID
		}
		a, b := seed(projectID, memberID, 17), seed(otherID, outsiderID, 29)
		read := func(headers map[string]string, query string) map[string]domain.WorkflowMetrics {
			t.Helper()
			var rows []domain.WorkflowMetrics
			request(http.MethodGet, path+query, nil, headers, http.StatusOK, &rows)
			result := map[string]domain.WorkflowMetrics{}
			for _, m := range rows {
				result[m.WorkflowID] = m
			}
			return result
		}
		request(http.MethodGet, path+"?projectId="+otherID, nil, viewer, http.StatusForbidden, nil)
		for _, query := range []string{"", "?projectId=" + projectID} {
			rows := read(viewer, query)
			m := rows[shared]
			if m.TotalRuns != 1 || m.TotalTokens != 17 || len(m.RecentRuns) != 1 || m.RecentRuns[0].ID != a || len(m.NodeMetrics) != 1 || m.NodeMetrics[0].Name != "Gate" {
				t.Fatalf("project scope %q: %+v", query, m)
			}
			approved := rows[workflowID]
			if approved.SucceededRuns != 1 || approved.AverageDuration != lookup.Nodes["review"].FinishedAt.Sub(run.CreatedAt).Milliseconds() {
				t.Fatalf("approved metrics: %+v", approved)
			}
		}
		other := read(outsider, "")
		if m := other[shared]; m.TotalRuns != 1 || m.TotalTokens != 29 || len(m.RecentRuns) != 1 || m.RecentRuns[0].ID != b || other[workflowID].WorkflowID != "" {
			t.Fatalf("other project metrics: %+v", other)
		}
		_, empty := register("native-metrics-empty")
		if m := read(empty, "")[shared]; m.WorkflowID != shared || m.TotalRuns != 0 || m.LastRunAt != nil || len(m.RecentRuns) != 0 {
			t.Fatalf("empty project set: %+v", m)
		}
		if err := workflows.DeleteWorkflow(shared); err != nil {
			t.Fatal(err)
		}
		if m := read(viewer, "")[shared]; m.TotalRuns != 1 || len(m.NodeMetrics) != 1 || m.NodeMetrics[0].Name != "gate" {
			t.Fatalf("retired workflow metrics: %+v", m)
		}
	})
}
