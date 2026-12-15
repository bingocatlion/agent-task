// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/workflowstore"

	"github.com/gin-gonic/gin"
)

func TestMongoWorkflowHTTPCatalogPermissionsAndHistory(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	accounts, err := executionmongo.OpenAccountsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := executionmongo.OpenTokensRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	assets, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(assets.Close)
	workflows, err := executionmongo.OpenWorkflowsRepo(ctx, db, executionmongo.WorkflowLookups{Sandbox: assets.LookupWorkflowSandbox})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	user := func(label string, admin bool) (int64, map[string]string) {
		t.Helper()
		login := "fixture-mongo-workflow-" + label
		account, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || account.ID <= 0 {
			t.Fatalf("create fixture account %q: %v", label, err)
		}
		if admin {
			if err := accounts.SetUserPlatformRole(account.ID, domain.PlatformRoleAdmin); err != nil {
				t.Fatal(err)
			}
		}
		raw := "fixture-workflow-api-token-" + label
		digest := sha256.Sum256([]byte(raw))
		if err := tokens.PutAPIToken(domain.APIToken{ID: login, UserID: account.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
			t.Fatal(err)
		}
		return account.ID, map[string]string{"Authorization": "Bearer " + raw}
	}
	owner, ownerToken := user("owner", false)
	member, memberToken := user("member", false)
	viewer, viewerToken := user("viewer", false)
	_, outsiderToken := user("outsider", false)
	_, adminToken := user("admin", true)
	const project, genericID, workflowID = "mongo-workflow-http-project", "mongo-workflow-http-generic", "mongo-workflow-http-project-graph"
	if err := projects.PutProject(domain.Project{
		ID: project, Name: "Workflow catalog project", OwnerID: owner,
		Members: []domain.ProjectMember{{UserID: member, Role: domain.ProjectRoleMember}, {UserID: viewer, Role: domain.ProjectRoleViewer}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := workflows.PutGenericTemplate(workflowstore.GenericTemplate{
		Workflow: domain.WorkflowDefinition{ID: genericID, Name: "Generic fixture", AutoSelectSandbox: true},
		Agents:   []domain.AgentDefinition{{ID: "generic-role-fixture", Name: "Generic role", Version: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	// The SQL fixture supplies the existing agent, sandbox and notification
	// catalogs. Accounts, tokens, projects, workflows and history use MongoDB.
	d := &deps{repo: assets, accountStore: accounts, tokenStore: tokens, projectAccess: projects, workflowReader: workflows}
	h := &catalogHandlers{deps: d, workflowStore: workflows, assetStore: assets.CatalogRepo}
	router := gin.New()
	router.Use((&tokenHandlers{deps: d}).userAccessAuth())
	router.GET("/api/workflows", h.workflows)
	router.PUT("/api/workflows", h.workflows)
	router.GET("/api/workflows/:id", h.workflow)
	router.GET("/api/workflows/:id/agents", h.workflow)
	router.GET("/api/workflows/:id/revisions", h.workflow)
	router.GET("/api/workflows/:id/revisions/:rev", h.workflow)
	router.POST("/api/workflows/:id/revisions/:rev/restore", h.workflow)
	router.POST("/api/workflows/:id/publish", h.workflow)
	const catalog = "/api/workflows"
	const detail = catalog + "/" + workflowID
	const generic = catalog + "/" + genericID
	check := func(method, path string, body any, credential map[string]string, status int) []byte {
		t.Helper()
		response := requestWithHeaders(t, router, method, path, body, credential)
		if response.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, response.Code, status, response.Body.String())
		}
		return response.Body.Bytes()
	}
	read := func(raw []byte) domain.WorkflowDefinition {
		t.Helper()
		var wf domain.WorkflowDefinition
		if err := json.Unmarshal(raw, &wf); err != nil || wf.ID == "" {
			t.Fatalf("invalid workflow response: %v", err)
		}
		return wf
	}
	check(http.MethodGet, catalog, nil, nil, http.StatusUnauthorized)
	draft := domain.WorkflowDefinition{ID: workflowID, Name: "Private fixture", ProjectID: project, AutoSelectSandbox: true}
	check(http.MethodPut, catalog, draft, viewerToken, http.StatusForbidden)
	private := read(check(http.MethodPut, catalog, draft, memberToken, http.StatusOK))
	check(http.MethodGet, detail, nil, viewerToken, http.StatusOK)
	check(http.MethodGet, detail, nil, outsiderToken, http.StatusForbidden)
	var visible []domain.WorkflowDefinition
	if err := json.Unmarshal(check(http.MethodGet, catalog, nil, outsiderToken, http.StatusOK), &visible); err != nil ||
		len(visible) != 1 || visible[0].ID != genericID || !visible[0].Generic {
		t.Fatal("catalog exposed a private MongoDB workflow to an unrelated account")
	}
	private.Description = "Member revision"
	edited := read(check(http.MethodPut, catalog, private, memberToken, http.StatusOK))
	check(http.MethodPut, catalog, private, ownerToken, http.StatusConflict)
	var history []domain.DefinitionRevision
	if err := json.Unmarshal(check(http.MethodGet, detail+"/revisions", nil, viewerToken, http.StatusOK), &history); err != nil ||
		len(history) != 1 || history[0].Revision != private.Revision {
		t.Fatal("workflow history did not preserve the earlier member edit")
	}
	revision := detail + "/revisions/" + history[0].ID
	check(http.MethodGet, revision, nil, outsiderToken, http.StatusForbidden)
	check(http.MethodGet, generic+"/revisions/"+history[0].ID, nil, ownerToken, http.StatusNotFound)
	check(http.MethodPost, revision+"/restore", nil, viewerToken, http.StatusForbidden)
	restored := read(check(http.MethodPost, revision+"/restore", nil, ownerToken, http.StatusOK))
	if restored.Description != "" || restored.Revision != edited.Revision+1 {
		t.Fatal("HTTP restore did not create a new revision of the earlier workflow")
	}
	check(http.MethodPost, detail+"/publish", nil, viewerToken, http.StatusForbidden)
	published := read(check(http.MethodPost, detail+"/publish", nil, ownerToken, http.StatusOK))
	again := read(check(http.MethodPost, detail+"/publish", nil, ownerToken, http.StatusOK))
	if published.Revision != restored.Revision+1 || published.PublishedRevision != published.Revision || again.Revision != published.Revision {
		t.Fatal("HTTP publication was not idempotent")
	}
	genericWF := read(check(http.MethodGet, generic, nil, outsiderToken, http.StatusOK))
	var bundle []domain.AgentDefinition
	if err := json.Unmarshal(check(http.MethodGet, generic+"/agents", nil, viewerToken, http.StatusOK), &bundle); err != nil ||
		len(bundle) != 1 || bundle[0].ID != "generic-role-fixture" {
		t.Fatal("workflow HTTP handler did not use the MongoDB bundle catalog")
	}
	genericWF.Description = "Updated by MongoDB platform admin"
	check(http.MethodPut, catalog, genericWF, ownerToken, http.StatusConflict)
	if updated := read(check(http.MethodPut, catalog, genericWF, adminToken, http.StatusOK)); updated.Description != genericWF.Description ||
		!updated.Generic || updated.ProjectID != "" {
		t.Fatal("persisted platform admin could not edit the platform template in MongoDB")
	}
}
