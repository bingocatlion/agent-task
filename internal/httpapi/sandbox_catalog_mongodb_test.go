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

	"github.com/gin-gonic/gin"
)

func TestMongoAssetSandboxHTTPWorkflowAndPermissions(t *testing.T) {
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
	assets, err := executionmongo.OpenAssetsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	workflows, err := executionmongo.OpenWorkflowsRepo(ctx, db, executionmongo.WorkflowLookups{
		Sandbox: assets.LookupWorkflowSandbox, AgentScopes: assets.ValidateWorkflowAgentScopes,
	})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sql.Close)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")

	identity := func(label string, admin bool) (int64, map[string]string) {
		t.Helper()
		login := "mongo-sandbox-" + label
		account, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || account.ID <= 0 {
			t.Fatalf("create fixture account %q: %v", label, err)
		}
		if admin {
			if err := accounts.SetUserPlatformRole(account.ID, domain.PlatformRoleAdmin); err != nil {
				t.Fatal(err)
			}
		}
		raw := "fixture-sandbox-api-token-" + label
		digest := sha256.Sum256([]byte(raw))
		if err := tokens.PutAPIToken(domain.APIToken{ID: login, UserID: account.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
			t.Fatal(err)
		}
		return account.ID, map[string]string{"Authorization": "Bearer " + raw}
	}
	owner, ownerToken := identity("owner", false)
	viewer, viewerToken := identity("viewer", false)
	outsider, outsiderToken := identity("outsider", false)
	_, adminToken := identity("admin", true)
	const project, foreign = "sandbox-project", "sandbox-foreign"
	if err := projects.PutProject(domain.Project{
		ID: project, Name: "Sandbox owner project", OwnerID: owner, Members: []domain.ProjectMember{{UserID: viewer, Role: domain.ProjectRoleViewer}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := projects.PutProject(domain.Project{ID: foreign, Name: "Sandbox foreign project", OwnerID: outsider}); err != nil {
		t.Fatal(err)
	}
	role := domain.AgentDefinition{ID: "mongo-sandbox-role", Name: "Mongo sandbox role", ProjectID: project}
	if err := assets.SaveAgent(role, domain.AgentDefinition{}); err != nil {
		t.Fatal(err)
	}
	d := &deps{
		repo: sql, projectAccess: projects, accountStore: accounts, tokenStore: tokens,
		workflowReader: workflows, sandboxStore: assets,
	}
	h := &catalogHandlers{deps: d, workflowStore: workflows, assetStore: assets}
	router := gin.New()
	router.Use((&tokenHandlers{deps: d}).userAccessAuth(), d.assetWriteGuard())
	const sandboxPath, workflowPath = "/api/sandboxes", "/api/workflows"
	router.GET(sandboxPath, h.sandboxes)
	router.PUT(sandboxPath, h.sandboxes)
	router.DELETE(sandboxPath, h.sandboxes)
	router.PUT(workflowPath, h.workflows)
	router.DELETE(workflowPath+"/:id", h.workflow)
	check := func(method, path string, body any, headers map[string]string, status int) []byte {
		t.Helper()
		response := requestWithHeaders(t, router, method, path, body, headers)
		if response.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, response.Code, status, response.Body.String())
		}
		return response.Body.Bytes()
	}

	profile := domain.SandboxProfile{ID: "mongo-private-sandbox", Name: "Mongo sandbox", ProjectID: project, Driver: domain.SandboxDriverNative}
	check(http.MethodPut, sandboxPath, profile, viewerToken, http.StatusForbidden)
	check(http.MethodPut, sandboxPath, profile, ownerToken, http.StatusOK)
	if _, found := sql.Sandbox(profile.ID); found {
		t.Fatal("sandbox write reached the SQL fallback")
	}
	check(http.MethodPut, sandboxPath, domain.SandboxProfile{
		ID: profile.ID, Name: "Attempted ID collision", ProjectID: foreign, Driver: domain.SandboxDriverNative,
	}, outsiderToken, http.StatusForbidden)
	visible := func(headers map[string]string, want bool) {
		t.Helper()
		var rows []domain.SandboxProfile
		if err := json.Unmarshal(check(http.MethodGet, sandboxPath+"?projectId="+project, nil, headers, http.StatusOK), &rows); err != nil {
			t.Fatal(err)
		}
		found := false
		for _, row := range rows {
			found = found || row.ID == profile.ID
		}
		if found != want {
			t.Fatal("sandbox listing did not honor the project's read boundary")
		}
	}
	visible(viewerToken, true)
	visible(outsiderToken, false)
	reserved := domain.SandboxProfile{
		ID: " GENERIC-DOCKER ", Name: "Platform override", ProjectID: "platform", Driver: domain.SandboxDriverNative, Shared: true,
	}
	check(http.MethodPut, sandboxPath, reserved, ownerToken, http.StatusForbidden)
	check(http.MethodPut, sandboxPath, reserved, adminToken, http.StatusOK)
	if stored, found := assets.Sandbox(domain.PlatformDefaultSandboxID); !found || stored.Name != reserved.Name || !stored.Shared {
		t.Fatal("reserved sandbox override did not reach the platform MongoDB catalog")
	}

	wf := domain.WorkflowDefinition{
		ID: "mongo-sandbox-bound-workflow", Name: "Mongo sandbox workflow", ProjectID: project, SandboxProfileID: profile.ID,
		Nodes: []domain.WorkflowNode{{ID: "fixture", Name: "Fixture", Type: "agent", AgentID: role.ID}},
	}
	check(http.MethodPut, workflowPath, wf, ownerToken, http.StatusOK)
	if stored, found := workflows.Workflow(wf.ID); !found || stored.SandboxProfileID != profile.ID {
		t.Fatal("workflow did not persist its private MongoDB sandbox binding")
	}
	foreignWF := wf
	foreignWF.ID, foreignWF.ProjectID, foreignWF.Nodes = "borrowed-sandbox", foreign, nil
	check(http.MethodPut, workflowPath, foreignWF, outsiderToken, http.StatusBadRequest)
	check(http.MethodDelete, sandboxPath+"?id="+profile.ID, nil, outsiderToken, http.StatusForbidden)
	check(http.MethodDelete, sandboxPath+"?id="+profile.ID, nil, ownerToken, http.StatusConflict)
	check(http.MethodDelete, workflowPath+"/"+wf.ID, nil, ownerToken, http.StatusNoContent)
	check(http.MethodDelete, sandboxPath+"?id="+profile.ID, nil, ownerToken, http.StatusNoContent)
	if _, found := assets.Sandbox(profile.ID); found {
		t.Fatal("deleted project sandbox remained in MongoDB")
	}
}
