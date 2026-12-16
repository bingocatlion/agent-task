// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/runtime"
	"agentflow/internal/workflowstore"
)

func TestMongoFixedExecutionMCPConfigurationRoutes(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	configureMCPFixtureAuth(t)
	stores, _, err := executionmongo.OpenExecutionStores(ctx, db, nil)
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
	router, background, err := NewFixedExecutionServer(ctx, worker, ExecutionHTTPStorage{
		Runs: stores.Runs, Projects: stores.Projects, Accounts: stores.Accounts, Tokens: stores.Tokens,
		Workflows: stores.Workflows, Issues: stores.Issues, Repositories: stores.Repositories,
		ProjectCredentials: stores.ProjectCredentials, Assets: stores.Assets, Sandboxes: stores.Assets, Workspaces: stores.Runs,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(background.Stop)
	exerciseFixedMCPConfiguration(t, router, stores.Assets, stores.Projects.PutProject)
}

func TestScyllaFixedExecutionMCPConfigurationRoutes(t *testing.T) {
	ctx, _, session, keyspace := newScyllaHTTPFixture(t)
	configureMCPFixtureAuth(t)
	accounts := requireNativeHTTPStore(t, func() (*scylladb.AccountsRepo, error) {
		return scylladb.OpenAccountsRepo(ctx, session, keyspace)
	})
	projects := requireNativeHTTPStore(t, func() (*scylladb.ProjectsRepo, error) {
		return scylladb.OpenProjectsRepo(ctx, session, keyspace)
	})
	tokens := requireNativeHTTPStore(t, func() (*scylladb.TokensRepo, error) {
		return scylladb.OpenTokensRepo(ctx, session, keyspace, accounts)
	})
	runners := requireNativeHTTPStore(t, func() (*scylladb.RunnersRepo, error) {
		return scylladb.OpenRunnersRepo(ctx, session, keyspace, accounts, projects)
	})
	tasks := requireNativeHTTPStore(t, func() (*scylladb.RunnerTasksRepo, error) {
		return scylladb.OpenRunnerTasksRepo(ctx, session, keyspace, runners)
	})
	runs := requireNativeHTTPStore(t, func() (*scylladb.RunsRepo, error) {
		return scylladb.OpenRunsRepo(ctx, session, keyspace)
	})
	blobs := requireNativeHTTPStore(t, func() (*scylladb.ArtifactsRepo, error) {
		return scylladb.OpenArtifactsRepo(ctx, session, keyspace)
	})
	admission := requireNativeHTTPStore(t, func() (*scylladb.FixedAdmissionCoordinator, error) {
		return scylladb.OpenFixedAdmissionCoordinator(ctx, session, keyspace, runs, runners)
	})
	sandboxes := requireNativeHTTPStore(t, func() (*scylladb.SandboxRepo, error) {
		return scylladb.OpenSandboxRepo(ctx, session, keyspace)
	})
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
	httpRuns := requireNativeHTTPStore(t, func() (*scylladb.ExecutionRunHTTPRepo, error) {
		return scylladb.OpenExecutionRunHTTPRepo(runs, blobs, tasks)
	})
	actions := requireNativeHTTPStore(t, func() (NativeFixedRunCommands, error) {
		return NewScyllaFixedRunCommands(runs, blobs, admission, tasks, nil)
	})
	router, background, err := NewScyllaExecutionServer(ctx, ExecutionHTTPStorage{
		Runs: httpRuns, Projects: projects, Accounts: accounts, Tokens: tokens,
		Workflows: workflows, Issues: issues, Repositories: repositories,
		ProjectCredentials: credentials, Assets: assets, Sandboxes: sandboxes,
	}, nativeHTTPRunnerStore{runners, tasks}, actions)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(background.Stop)
	exerciseFixedMCPConfiguration(t, router, assets, projects.PutProject)
}

func configureMCPFixtureAuth(t *testing.T) {
	t.Helper()
	t.Setenv("AGENTFLOW_ALLOW_SIGNUP", "true")
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "false")
	t.Setenv("AGENTFLOW_TRUST_IDENTITY_HEADERS", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "isolated-fixed-mcp-configuration-fixture")
}

func exerciseFixedMCPConfiguration(t *testing.T, router http.Handler, assets assetstore.ScopedMCP, putProject func(domain.Project) error) {
	t.Helper()
	const base = "/api/mcp-servers"
	const origin = "http://example.com"
	call := func(method, path string, body any, headers map[string]string, expected int) *httptest.ResponseRecorder {
		t.Helper()
		response := requestWithHeaders(t, router, method, path, body, headers)
		if response.Code != expected {
			t.Fatalf("%s %s returned HTTP %d, want %d", method, path, response.Code, expected)
		}
		return response
	}
	decodeResponse := func(response *httptest.ResponseRecorder, value any) {
		t.Helper()
		if err := json.Unmarshal(response.Body.Bytes(), value); err != nil {
			t.Fatal(err)
		}
	}
	register := func(login string) (int64, map[string]string) {
		t.Helper()
		response := call(http.MethodPost, "/api/auth/register",
			map[string]string{"login": login, "password": "temporary-mcp-fixture-password"}, map[string]string{"Origin": origin}, http.StatusOK)
		var receipt struct{ User domain.User }
		decodeResponse(response, &receipt)
		for _, cookie := range response.Result().Cookies() {
			if cookie.Name == authCookieName && cookie.HttpOnly && cookie.Value != "" && receipt.User.ID > 0 {
				return receipt.User.ID, map[string]string{"Cookie": cookie.Name + "=" + cookie.Value, "Origin": origin}
			}
		}
		t.Fatal("signup did not issue the expected native session")
		return 0, nil
	}

	call(http.MethodGet, base, nil, nil, http.StatusUnauthorized)
	_, admin := register("mcp-bootstrap-admin")
	ownerID, owner := register("mcp-project-owner")
	viewerID, viewer := register("mcp-project-viewer")
	outsiderID, outsider := register("mcp-other-owner")
	const projectA, projectB = "mcp-project-a", "mcp-project-b"
	for _, project := range []domain.Project{
		{ID: projectA, Name: "MCP project A", OwnerID: ownerID,
			Members: []domain.ProjectMember{{UserID: viewerID, Role: domain.ProjectRoleViewer}}},
		{ID: projectB, Name: "MCP project B", OwnerID: outsiderID},
	} {
		if err := putProject(project); err != nil {
			t.Fatal(err)
		}
	}

	projectConfig := func(id, projectID string) domain.MCPServerDefinition {
		return domain.MCPServerDefinition{ID: id, Name: id, Scope: "project", ProjectID: projectID,
			Transport: "http", URL: "https://unreachable.example.invalid/mcp"}
	}
	project := projectConfig("config-a", projectA)
	project.Headers = map[string]string{"Authorization": "fixture-header-value", "X-Secret-Ref": "${secret:FIXTURE}"}
	project.Environment = map[string]string{"MCP_TEST_SECRET": "fixture-environment-value", "MODE": "test"}
	verifyMasked := func(server domain.MCPServerDefinition) {
		t.Helper()
		if server.Headers["Authorization"] != domain.MaskedSecretValue || server.Headers["X-Secret-Ref"] != "${secret:FIXTURE}" ||
			server.Environment["MCP_TEST_SECRET"] != domain.MaskedSecretValue || server.Environment["MODE"] != "test" {
			t.Fatal("public configuration did not preserve the credential masking contract")
		}
	}
	var saved domain.MCPServerDefinition
	decodeResponse(call(http.MethodPut, base, project, owner, http.StatusOK), &saved)
	verifyMasked(saved)
	call(http.MethodPut, base, project, viewer, http.StatusForbidden)
	call(http.MethodPut, base, project, outsider, http.StatusForbidden)
	call(http.MethodDelete, base+"?id="+project.ID, nil, viewer, http.StatusForbidden)

	global := domain.MCPServerDefinition{ID: "config-global", Name: "Global", Transport: "http", URL: project.URL}
	call(http.MethodPut, base, global, owner, http.StatusForbidden)
	call(http.MethodPut, base, global, admin, http.StatusOK)
	other := projectConfig("config-b", projectB)
	call(http.MethodPut, base, other, outsider, http.StatusOK)
	personal := global
	personal.ID, personal.Scope, personal.OwnerUserID = "config-personal", "personal", viewerID
	var ownConfig domain.MCPServerDefinition
	decodeResponse(call(http.MethodPut, base, personal, owner, http.StatusOK), &ownConfig)
	if ownConfig.OwnerUserID != ownerID {
		t.Fatal("personal configuration was assigned to the request payload user")
	}
	call(http.MethodDelete, base+"?id="+personal.ID, nil, admin, http.StatusForbidden)

	checkList := func(headers map[string]string, expected ...string) {
		t.Helper()
		var configs []domain.MCPServerDefinition
		decodeResponse(call(http.MethodGet, base, nil, headers, http.StatusOK), &configs)
		ids := make([]string, 0, len(configs))
		for _, server := range configs {
			ids = append(ids, server.ID)
			if server.ID == project.ID {
				verifyMasked(server)
			}
		}
		slices.Sort(ids)
		if !slices.Equal(ids, expected) {
			t.Fatalf("visible MCP IDs = %v, want %v", ids, expected)
		}
	}
	checkList(owner, project.ID, global.ID, personal.ID)
	checkList(viewer, project.ID, global.ID)
	checkList(outsider, other.ID, global.ID)
	checkList(admin, project.ID, other.ID, global.ID)

	denied := projectConfig("not-imported", projectA)
	call(http.MethodPost, base+"/import", []domain.MCPServerDefinition{denied, other}, owner, http.StatusForbidden)
	if _, ok := assets.MCPServer(denied.ID); ok {
		t.Fatal("unauthorized batch published its authorized prefix")
	}
	repeated := denied
	repeated.ID = "NOT-IMPORTED"
	call(http.MethodPost, base+"/import", []domain.MCPServerDefinition{denied, repeated}, owner, http.StatusBadRequest)
	market := global
	market.ID, market.MarketID = "forged-market", "fixture-market-id"
	call(http.MethodPut, base, market, admin, http.StatusBadRequest)
	call(http.MethodPost, base+"/import", []domain.MCPServerDefinition{market}, admin, http.StatusBadRequest)

	const marketInstall = "/api/mcp-market/install"
	call(http.MethodGet, "/api/mcp-market", nil, nil, http.StatusUnauthorized)
	var catalog struct{ Items []mcpMarketItem }
	decodeResponse(call(http.MethodGet, "/api/mcp-market?q=github", nil, viewer, http.StatusOK), &catalog)
	if !slices.ContainsFunc(catalog.Items, func(item mcpMarketItem) bool { return item.ID == "github" }) {
		t.Fatal("the fixed execution market omitted the bundled GitHub entry")
	}
	install := map[string]string{"marketId": "github", "scope": "project", "projectId": projectA}
	call(http.MethodPost, marketInstall, install, outsider, http.StatusForbidden)
	call(http.MethodPost, marketInstall, install, viewer, http.StatusForbidden)
	occupied := projectConfig(mcpInstallID("github", "project", projectA), projectB)
	call(http.MethodPut, base, occupied, outsider, http.StatusOK)
	statuses := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		go func() {
			statuses <- requestWithHeaders(t, router, http.MethodPost, marketInstall, install, owner)
		}()
	}
	first, second := <-statuses, <-statuses
	if second.Code == http.StatusCreated {
		first, second = second, first
	}
	if first.Code != http.StatusCreated || second.Code != http.StatusConflict {
		t.Fatalf("concurrent market installs returned %d and %d", first.Code, second.Code)
	}
	var marketConfig domain.MCPServerDefinition
	decodeResponse(first, &marketConfig)
	entry, found := assets.MCPServer(marketConfig.ID)
	if !found || entry.ProjectID != projectA || entry.Scope != "project" || entry.MarketID != "github" ||
		entry.ID == occupied.ID || entry.AuthType != "github-token" {
		t.Fatalf("invalid project market install: %+v", entry)
	}
	if preserved, found := assets.MCPServer(occupied.ID); !found || preserved.ProjectID != projectB || preserved.URL != occupied.URL || preserved.MarketID != "" {
		t.Fatal("market install changed another project's MCP")
	}
	call(http.MethodPut, base, marketConfig, owner, http.StatusBadRequest)
	call(http.MethodDelete, base+"?id="+marketConfig.ID, nil, viewer, http.StatusForbidden)
	call(http.MethodDelete, base+"?id="+marketConfig.ID, nil, owner, http.StatusOK)
	call(http.MethodDelete, base+"?id="+occupied.ID, nil, outsider, http.StatusOK)

	market.Headers = project.Headers
	market.Environment = project.Environment
	market.OwnerUserID = viewerID
	market.ProjectID = projectB
	var custom domain.MCPServerDefinition
	decodeResponse(call(http.MethodPost, base+"/custom", map[string]any{"scope": "personal", "server": market},
		owner, http.StatusCreated), &custom)
	verifyMasked(custom)
	storedCustom, found := assets.MCPServer(custom.ID)
	if !found || custom.OwnerUserID != ownerID || custom.ProjectID != "" || custom.MarketID != "" ||
		storedCustom.Headers["Authorization"] != project.Headers["Authorization"] {
		t.Fatal("custom install accepted forged ownership or lost stored credentials")
	}
	call(http.MethodDelete, base+"?id="+custom.ID, nil, viewer, http.StatusForbidden)
	call(http.MethodDelete, base+"?id="+custom.ID, nil, owner, http.StatusOK)

	var imported struct {
		Imported int
		Servers  []domain.MCPServerDefinition
	}
	saved.Description = "Updated by native batch import"
	decodeResponse(call(http.MethodPost, base+"/import", []domain.MCPServerDefinition{saved, denied}, owner, http.StatusOK), &imported)
	if imported.Imported != 2 || len(imported.Servers) != 2 || imported.Servers[0].ID != saved.ID || imported.Servers[1].ID != denied.ID {
		t.Fatal("unexpected native batch import receipt")
	}
	verifyMasked(imported.Servers[0])
	stored, ok := assets.MCPServer(project.ID)
	if !ok || stored.Description != saved.Description || stored.Headers["Authorization"] != project.Headers["Authorization"] ||
		stored.Environment["MCP_TEST_SECRET"] != project.Environment["MCP_TEST_SECRET"] {
		t.Fatal("masked round-trip failed to preserve stored configuration")
	}

	files := base + "/" + project.ID + "/files"
	payload := []byte{0, 1, 255, 10}
	upload := func(headers map[string]string, expected int) *httptest.ResponseRecorder {
		t.Helper()
		var body bytes.Buffer
		writer := multipart.NewWriter(&body)
		addFilePart(writer, "files", "fixture.bin", payload)
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, files, &body)
		req.Header.Set("Content-Type", writer.FormDataContentType())
		for name, value := range headers {
			req.Header.Set(name, value)
		}
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		if response.Code != expected {
			t.Fatalf("upload returned HTTP %d, want %d", response.Code, expected)
		}
		return response
	}
	upload(viewer, http.StatusForbidden)
	var withFile domain.MCPServerDefinition
	decodeResponse(upload(owner, http.StatusOK), &withFile)
	verifyMasked(withFile)
	if len(withFile.FileRefs) != 1 || withFile.FileRefs[0].Path != "fixture.bin" {
		t.Fatal("upload did not return the stored attachment")
	}
	file := files + "/fixture.bin"
	call(http.MethodGet, file, nil, viewer, http.StatusForbidden)
	call(http.MethodGet, file, nil, outsider, http.StatusForbidden)
	if got := call(http.MethodGet, file, nil, owner, http.StatusOK).Body.Bytes(); !bytes.Equal(got, payload) {
		t.Fatal("downloaded bytes differ from the native attachment")
	}
	if err := assets.DeleteMCPServerForSnapshot(stored); !errors.Is(err, assetstore.ErrMCPServerChanged) {
		t.Fatalf("stale definition deletion returned %v", err)
	}
	call(http.MethodDelete, file, nil, viewer, http.StatusForbidden)
	call(http.MethodDelete, file, nil, owner, http.StatusOK)
	call(http.MethodGet, file, nil, owner, http.StatusNotFound)

	moved := saved
	moved.ProjectID = projectB
	call(http.MethodPost, base+"/import", []domain.MCPServerDefinition{moved}, owner, http.StatusForbidden)
	call(http.MethodPost, base+"/import", []domain.MCPServerDefinition{moved}, admin, http.StatusOK)
	if current, ok := assets.MCPServer(project.ID); !ok || current.ProjectID != projectB ||
		current.Headers["Authorization"] != "" || current.Environment["MCP_TEST_SECRET"] != "" {
		t.Fatal("authorized import did not move the definition without recycling masked secrets")
	}
	call(http.MethodDelete, base+"?id="+project.ID, nil, owner, http.StatusForbidden)
	call(http.MethodDelete, base+"?id="+project.ID, nil, outsider, http.StatusOK)
	call(http.MethodDelete, base+"?id="+project.ID, nil, outsider, http.StatusNotFound)
	if _, ok := assets.MCPServer(project.ID); ok {
		t.Fatal("authorized deletion left a definition in the selected backend")
	}

	// Imported catalogs can contain a marketplace definition. It remains
	// visible under its original project permissions and editable only by
	// removal through the ordinary configuration surface.
	installed := projectConfig("installed-market-config", projectA)
	installed.MarketID = "existing-market-fixture"
	if _, err := assets.SaveMCPServers(assetstore.MCPServerChange{Definition: installed}); err != nil {
		t.Fatal(err)
	}
	checkList(viewer, global.ID, installed.ID, denied.ID)
	checkList(outsider, other.ID, global.ID)
	call(http.MethodPut, base, installed, owner, http.StatusBadRequest)
	call(http.MethodPost, base+"/import", []domain.MCPServerDefinition{installed}, owner, http.StatusBadRequest)
	call(http.MethodGet, base+"/"+installed.ID+"/files/fixture.bin", nil, owner, http.StatusBadRequest)
	call(http.MethodDelete, base+"?id="+installed.ID, nil, owner, http.StatusOK)
}
