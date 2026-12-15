// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/projectcredentialstore"
	"agentflow/internal/repo"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/workflowstore"

	"github.com/gin-gonic/gin"
)

func TestScyllaExecutionProjectHTTPJoinCredentialsAndWorkflowBinding(t *testing.T) {
	ctx, writer, reader, keyspace := newScyllaHTTPFixture(t)
	t.Setenv("AGENTFLOW_PROJECT_CREDENTIAL_KEY", base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x74}, 32)))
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
	projectWriter, err := scylladb.OpenProjectsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	credentials, err := scylladb.OpenProjectCredentialsRepo(ctx, reader, keyspace, projects, accounts)
	if err != nil {
		t.Fatal(err)
	}
	assets, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(assets.Close)
	workflows, err := scylladb.OpenWorkflowsRepo(ctx, reader, keyspace, workflowstore.Lookups{
		Sandbox: assets.LookupWorkflowSandbox, CredentialBindings: credentials.ValidateWorkflowCredentialBindings,
	})
	if err != nil {
		t.Fatal(err)
	}
	user := func(label string) (int64, map[string]string) {
		t.Helper()
		login := "scylla-project-http-" + label
		account, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || account.ID <= 0 {
			t.Fatalf("create project fixture account: %v", err)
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
	owner, ownerToken := user("owner")
	maintainer, maintainerToken := user("maintainer")
	viewer, viewerToken := user("viewer")
	applicant, applicantToken := user("applicant")
	_, outsideToken := user("outside")
	const project = "scylla-project-team-http"
	const projectPath = "/api/projects/" + project
	const credentialPath = projectPath + "/credentials"
	const joinPaths = "/api/project-join-requests"
	if err := projectWriter.PutProject(domain.Project{ID: project, Name: "Scylla project fixture", OwnerID: owner,
		Members: []domain.ProjectMember{{UserID: maintainer, Role: domain.ProjectRoleMaintainer}, {UserID: viewer, Role: domain.ProjectRoleViewer}},
	}); err != nil {
		t.Fatal(err)
	}
	settings := &projectCredentialHTTPSettings{ProjectsRepo: projects}
	d := &deps{fixedExecution: true, repo: assets, accountStore: accounts, tokenStore: tokens, projectAccess: projects,
		projectSettings: settings, credentialStore: credentials, workflowReader: workflows, sandboxStore: assets.CatalogRepo}
	router := gin.New()
	router.Use((&tokenHandlers{deps: d}).userAccessAuth())
	registerFixedProjectRoutes(router, &projectsHandlers{deps: d, store: projects}, &projectCredentialsHandlers{deps: d})
	registerFixedWorkflowRoutes(router, &catalogHandlers{deps: d, workflowStore: workflows, assetStore: assets.CatalogRepo})
	check := func(method, path string, body any, token map[string]string, status int) []byte {
		t.Helper()
		response := requestWithHeaders(t, router, method, path, body, token)
		if response.Code != status {
			t.Fatalf("%s %s received %d, want %d: %s", method, path, response.Code, status, response.Body.String())
		}
		return response.Body.Bytes()
	}
	check(http.MethodGet, projectPath, nil, applicantToken, http.StatusForbidden)
	request := map[string]string{"role": "member", "reason": "Need to contribute to the project"}
	var join domain.ProjectJoinRequest
	if err := json.Unmarshal(check(http.MethodPost, projectPath+"/join-requests", request, applicantToken, http.StatusOK), &join); err != nil ||
		join.ID <= 0 || join.ID > (1<<53)-1 || join.UserID != applicant || join.Status != domain.JoinRequestPending {
		t.Fatal("join did not return a pending request with the applicant identity")
	}
	check(http.MethodPost, projectPath+"/join-requests", request, applicantToken, http.StatusConflict)
	var listed []domain.ProjectJoinRequest
	if err := json.Unmarshal(check(http.MethodGet, joinPaths+"?projectId="+project, nil, outsideToken, http.StatusOK), &listed); err != nil || len(listed) != 0 {
		t.Fatal("an unrelated account received another user's join request")
	}
	joinPath := joinPaths + "/" + strconv.FormatInt(join.ID, 10)
	approve := joinPath + "/approve"
	check(http.MethodPost, approve, nil, viewerToken, http.StatusForbidden)
	check(http.MethodPost, approve, map[string]string{"role": "maintainer"}, maintainerToken, http.StatusForbidden)
	var decision domain.ProjectJoinRequest
	if err := json.Unmarshal(check(http.MethodPost, approve, nil, maintainerToken, http.StatusOK), &decision); err != nil ||
		decision.ID != join.ID || decision.Status != domain.JoinRequestApproved || decision.ReviewerID != maintainer {
		t.Fatal("join decision did not preserve the original ID and approver")
	}
	check(http.MethodPost, approve, nil, maintainerToken, http.StatusConflict)
	check(http.MethodGet, projectPath, nil, applicantToken, http.StatusOK)

	secret := "fixture-only-project-credential-value"
	const variable = "TEAM_FIXTURE_TOKEN"
	input := domain.ProjectCredentialInput{Name: "Test service", Kind: domain.ProjectCredentialToken,
		Fields: []domain.ProjectCredentialVariableInput{{Name: variable, Value: &secret}}}
	check(http.MethodGet, credentialPath, nil, viewerToken, http.StatusForbidden)
	check(http.MethodPost, credentialPath, input, applicantToken, http.StatusForbidden)
	created := check(http.MethodPost, credentialPath, input, ownerToken, http.StatusCreated)
	var credential domain.ProjectCredential
	if err := json.Unmarshal(created, &credential); err != nil || credential.ID == "" || len(credential.Variables) != 1 || credential.Variables[0] != variable {
		t.Fatal("credential creation did not return the metadata and variable name")
	}
	metadata := check(http.MethodGet, credentialPath, nil, applicantToken, http.StatusOK)
	var list struct {
		Credentials []domain.ProjectCredential `json:"credentials"`
		CanManage   bool                       `json:"canManage"`
	}
	if err := json.Unmarshal(metadata, &list); err != nil || list.CanManage || len(list.Credentials) != 1 || list.Credentials[0].ID != credential.ID ||
		bytes.Contains(created, []byte(secret)) || bytes.Contains(metadata, []byte(secret)) || bytes.Contains(metadata, []byte("ciphertext")) {
		t.Fatal("metadata response changed role privileges or exposed credential values")
	}
	actor := projectcredentialstore.Actor{UserID: applicant}
	environment, err := credentials.ResolveProjectCredentialEnvForActor(ctx, project, []string{credential.ID}, actor, true)
	if err != nil || environment[variable] != secret {
		t.Fatal("the authorized runtime credential read did not return the sealed value")
	}
	const workflowsPath = "/api/workflows"
	const workflowID = "scylla-project-credential-workflow"
	workflow := domain.WorkflowDefinition{ID: workflowID, ProjectID: project, Name: "Credential binding fixture",
		AutoSelectSandbox: true, ProjectCredentialIDs: []string{credential.ID}}
	check(http.MethodPut, workflowsPath, workflow, viewerToken, http.StatusForbidden)
	if err := json.Unmarshal(check(http.MethodPut, workflowsPath, workflow, applicantToken, http.StatusOK), &workflow); err != nil || workflow.Revision <= 0 {
		t.Fatal("an approved project member could not bind the stored credential")
	}
	check(http.MethodPost, workflowsPath+"/"+workflow.ID+"/publish", nil, applicantToken, http.StatusOK)
	input.Disabled = true
	input.Fields[0].Value = nil
	check(http.MethodPut, credentialPath+"/"+credential.ID, input, maintainerToken, http.StatusOK)
	check(http.MethodPost, workflowsPath+"/"+workflow.ID+"/publish", nil, applicantToken, http.StatusBadRequest)

	settings.afterProjectRead = func(snapshot domain.Project) {
		settings.afterProjectRead = nil
		if snapshot.ID != project || !snapshot.HasMember(applicant) {
			t.Fatal("expected pre-revocation project membership")
		}
		snapshot.Members = []domain.ProjectMember{{UserID: maintainer, Role: domain.ProjectRoleMaintainer}, {UserID: viewer, Role: domain.ProjectRoleViewer}}
		if err := projectWriter.PutProject(snapshot); err != nil {
			t.Fatal(err)
		}
	}
	check(http.MethodGet, credentialPath, nil, applicantToken, http.StatusForbidden)
	check(http.MethodGet, projectPath, nil, applicantToken, http.StatusForbidden)
	check(http.MethodDelete, credentialPath+"/"+credential.ID, nil, ownerToken, http.StatusNoContent)
}

type projectCredentialHTTPSettings struct {
	*scylladb.ProjectsRepo
	afterProjectRead func(domain.Project)
}

func (r *projectCredentialHTTPSettings) Project(id string) (domain.Project, bool) {
	project, found := r.ProjectsRepo.Project(id)
	if found && r.afterProjectRead != nil {
		r.afterProjectRead(project)
	}
	return project, found
}
