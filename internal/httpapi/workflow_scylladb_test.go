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
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/workflowstore"

	"github.com/gin-gonic/gin"
)

func TestScyllaExecutionWorkflowHTTPPermissionsAndHistory(t *testing.T) {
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
	// The fixed handlers use the existing catalog to validate asset bindings.
	// The workflow, account, token and project state all reside in ScyllaDB.
	assets, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(assets.Close)
	lookups := workflowstore.Lookups{Sandbox: assets.LookupWorkflowSandbox}
	workflows, err := scylladb.OpenWorkflowsRepo(ctx, reader, keyspace, lookups)
	if err != nil {
		t.Fatal(err)
	}
	otherWorkflows, err := scylladb.OpenWorkflowsRepo(ctx, writer, keyspace, lookups)
	if err != nil {
		t.Fatal(err)
	}
	user := func(label string, admin bool) (int64, map[string]string) {
		t.Helper()
		login := "scylla-workflow-" + label
		account, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || account.ID <= 0 {
			t.Fatalf("create workflow account %q: %v", label, err)
		}
		if admin {
			if err := accounts.SetUserPlatformRole(account.ID, domain.PlatformRoleAdmin); err != nil {
				t.Fatal(err)
			}
		}
		raw, err := newAPIToken()
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256([]byte(raw))
		if err := tokens.PutAPIToken(domain.APIToken{ID: login, UserID: account.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
			t.Fatal(err)
		}
		return account.ID, map[string]string{"Authorization": "Bearer " + raw}
	}
	owner, ownerToken := user("owner", false)
	member, memberToken := user("member", false)
	viewer, viewerToken := user("viewer", false)
	otherOwner, otherToken := user("other-owner", false)
	_, adminToken := user("admin", true)
	const project, destination = "scylla-workflow-project", "scylla-workflow-destination"
	if err := projects.PutProject(domain.Project{ID: project, Name: "Workflow project", OwnerID: owner,
		Members: []domain.ProjectMember{{UserID: member, Role: domain.ProjectRoleMember}, {UserID: viewer, Role: domain.ProjectRoleViewer}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := projects.PutProject(domain.Project{ID: destination, Name: "Separate project", OwnerID: otherOwner}); err != nil {
		t.Fatal(err)
	}
	const genericID, workflowID = "scylla-workflow-template", "scylla-workflow-definition"
	if err := otherWorkflows.PutGenericTemplate(workflowstore.GenericTemplate{
		Workflow: domain.WorkflowDefinition{ID: genericID, Name: "Shared template", AutoSelectSandbox: true},
		Agents:   []domain.AgentDefinition{{ID: "bundled-agent", Name: "Bundled Agent", Version: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	memberships := &workflowTransitionProjects{ProjectsRepo: projects}
	d := &deps{fixedExecution: true, repo: assets, accountStore: accounts, tokenStore: tokens,
		projectAccess: memberships, workflowReader: workflows, sandboxStore: assets.CatalogRepo}
	router := gin.New()
	router.Use((&tokenHandlers{deps: d}).userAccessAuth())
	registerFixedWorkflowRoutes(router, &catalogHandlers{deps: d, workflowStore: workflows, assetStore: assets.CatalogRepo})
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
	draft := domain.WorkflowDefinition{ID: workflowID, Name: "Private LOOP", ProjectID: project, AutoSelectSandbox: true,
		Nodes: []domain.WorkflowNode{{ID: "script", Name: "Script", Type: "command", Command: "printf workflow"}}}
	check(http.MethodPut, catalog, draft, viewerToken, http.StatusForbidden)
	initial := read(check(http.MethodPut, catalog, draft, memberToken, http.StatusOK))
	if len(initial.Nodes) != 1 || initial.Nodes[0].Type != "script" || initial.Nodes[0].Script != draft.Nodes[0].Command {
		t.Fatal("workflow did not normalize the legacy command node")
	}
	check(http.MethodGet, detail, nil, viewerToken, http.StatusOK)
	check(http.MethodGet, detail, nil, otherToken, http.StatusForbidden)
	var visible []domain.WorkflowDefinition
	if err := json.Unmarshal(check(http.MethodGet, catalog, nil, otherToken, http.StatusOK), &visible); err != nil ||
		len(visible) != 1 || visible[0].ID != genericID || !visible[0].Generic {
		t.Fatal("workflow listing exposed a private project definition")
	}
	initial.Description = "Member revision"
	edited := read(check(http.MethodPut, catalog, initial, memberToken, http.StatusOK))
	check(http.MethodPut, catalog, initial, ownerToken, http.StatusConflict)
	var history []domain.DefinitionRevision
	if err := json.Unmarshal(check(http.MethodGet, detail+"/revisions", nil, viewerToken, http.StatusOK), &history); err != nil ||
		len(history) != 1 || history[0].Revision != initial.Revision {
		t.Fatal("history did not capture the earlier graph")
	}
	revision := detail + "/revisions/" + history[0].ID
	check(http.MethodGet, revision, nil, otherToken, http.StatusForbidden)
	check(http.MethodGet, generic+"/revisions/"+history[0].ID, nil, ownerToken, http.StatusNotFound)
	check(http.MethodPost, revision+"/restore", nil, viewerToken, http.StatusForbidden)
	restored := read(check(http.MethodPost, revision+"/restore", nil, ownerToken, http.StatusOK))
	if restored.Description != "" || restored.Revision != edited.Revision+1 {
		t.Fatal("restore did not retain the previous graph as a new revision")
	}
	check(http.MethodPost, detail+"/publish", nil, viewerToken, http.StatusForbidden)
	published := read(check(http.MethodPost, detail+"/publish", nil, ownerToken, http.StatusOK))
	replay := read(check(http.MethodPost, detail+"/publish", nil, ownerToken, http.StatusOK))
	if published.Revision != restored.Revision+1 || published.PublishedRevision != published.Revision || replay.Revision != published.Revision {
		t.Fatal("HTTP publish changed an already published revision")
	}
	var agents []domain.AgentDefinition
	if err := json.Unmarshal(check(http.MethodGet, generic+"/agents", nil, viewerToken, http.StatusOK), &agents); err != nil ||
		len(agents) != 1 || agents[0].ID != "bundled-agent" {
		t.Fatal("the workflow template lost its bundled Agent")
	}
	template := read(check(http.MethodGet, generic, nil, otherToken, http.StatusOK))
	template.Description = "Edited by the platform administrator"
	check(http.MethodPut, catalog, template, ownerToken, http.StatusForbidden)
	if saved := read(check(http.MethodPut, catalog, template, adminToken, http.StatusOK)); saved.Description != template.Description || !saved.Generic {
		t.Fatal("platform administrator could not edit the generic workflow")
	}
	moveDuringAuth := func(wf domain.WorkflowDefinition) {
		memberships.onMembership = func(id string) {
			if id != project {
				return
			}
			memberships.onMembership = nil
			wf.ProjectID = destination
			wf.Description = "Destination-only workflow"
			if _, err := otherWorkflows.SaveWorkflow(wf); err != nil {
				t.Fatalf("transfer workflow through the other connection: %v", err)
			}
		}
	}
	moveDuringAuth(published)
	check(http.MethodGet, detail+"/revisions", nil, viewerToken, http.StatusConflict)
	check(http.MethodGet, detail+"/revisions", nil, viewerToken, http.StatusForbidden)
	check(http.MethodGet, detail+"/revisions", nil, otherToken, http.StatusOK)

	draft.ID = "scylla-workflow-transfer-during-publish"
	pending := read(check(http.MethodPut, catalog, draft, ownerToken, http.StatusOK))
	moveDuringAuth(pending)
	check(http.MethodPost, catalog+"/"+pending.ID+"/publish", nil, ownerToken, http.StatusConflict)
	if current, ok := otherWorkflows.Workflow(pending.ID); !ok || current.ProjectID != destination || current.PublishedRevision != 0 {
		t.Fatal("a writer authorized against the original project published the moved workflow")
	}
}

type workflowTransitionProjects struct {
	*scylladb.ProjectsRepo
	onMembership func(string)
}

func (r *workflowTransitionProjects) ProjectMembership(id string) (domain.Project, bool, error) {
	if r.onMembership != nil {
		r.onMembership(id)
	}
	return r.ProjectsRepo.ProjectMembership(id)
}
