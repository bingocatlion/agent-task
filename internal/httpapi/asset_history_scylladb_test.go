// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runstore/scylladb"

	"github.com/gin-gonic/gin"
	"github.com/gocql/gocql"
)

type scyllaAgentHistoryMoveProbe struct {
	*scylladb.AssetsRepo
	beforeRevisionRead func(domain.AgentDefinition) error
}

func (p *scyllaAgentHistoryMoveProbe) AgentRevisionForSnapshot(agent domain.AgentDefinition, id string) (domain.DefinitionRevision, bool, error) {
	if hook := p.beforeRevisionRead; hook != nil {
		p.beforeRevisionRead = nil
		if err := hook(agent); err != nil {
			return domain.DefinitionRevision{}, false, err
		}
	}
	return p.AssetsRepo.AgentRevisionForSnapshot(agent, id)
}

func TestScyllaExecutionAgentHistoryHTTPFencesMoveAfterAuthorization(t *testing.T) {
	ctx, writer, reader, keyspace := newScyllaHTTPFixture(t)
	open := func(session *gocql.Session) (*scylladb.AccountsRepo, *scylladb.TokensRepo, *scylladb.ProjectsRepo, *scylladb.AssetsRepo) {
		t.Helper()
		accounts, err := scylladb.OpenAccountsRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		tokens, err := scylladb.OpenTokensRepo(ctx, session, keyspace, accounts)
		if err != nil {
			t.Fatal(err)
		}
		projects, err := scylladb.OpenProjectsRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		sandboxes, err := scylladb.OpenSandboxRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		assets, err := scylladb.OpenAssetsRepo(ctx, session, keyspace, sandboxes)
		if err != nil {
			t.Fatal(err)
		}
		return accounts, tokens, projects, assets
	}
	writerAccounts, writerTokens, writerProjects, writerAssets := open(writer)
	readerAccounts, readerTokens, readerProjects, readerAssets := open(reader)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_TRUST_IDENTITY_HEADERS", "false")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	account := func(label string) (int64, map[string]string) {
		t.Helper()
		login := "asset-history-" + label
		user, err := writerAccounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || user.ID <= 0 {
			t.Fatalf("create %s account: %v", label, err)
		}
		token, err := newAPIToken()
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256([]byte(token))
		if err := writerTokens.PutAPIToken(domain.APIToken{ID: login, Name: login, UserID: user.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
			t.Fatal(err)
		}
		return user.ID, map[string]string{"Authorization": "Bearer " + token}
	}
	owner, _ := account("fixture-owner")
	readerA, authA := account("reader-a")
	readerB, authB := account("reader-b")
	_, outsider := account("outsider")
	const projectA, projectB = "assets-history-a", "assets-history-b"
	for _, project := range []domain.Project{
		{ID: projectA, Name: "A", OwnerID: owner, Members: []domain.ProjectMember{{UserID: readerA, Role: domain.ProjectRoleViewer}}},
		{ID: projectB, Name: "B", OwnerID: owner, Members: []domain.ProjectMember{{UserID: readerB, Role: domain.ProjectRoleViewer}}},
	} {
		if err := writerProjects.PutProject(project); err != nil {
			t.Fatal(err)
		}
	}
	probe := &scyllaAgentHistoryMoveProbe{AssetsRepo: readerAssets}
	d := &deps{fixedExecution: true, accountStore: readerAccounts, tokenStore: readerTokens, projectAccess: readerProjects, projectSettings: readerProjects}
	handler := &catalogHandlers{deps: d, assetStore: probe}
	router := gin.New()
	router.Use((&tokenHandlers{deps: d}).userAccessAuth(), d.assetWriteGuard())
	router.GET("/api/agents/:id/revisions", handler.agent)
	router.GET("/api/agents/:id/revisions/:rev", handler.agent)
	get := func(path string, auth map[string]string, expected int) *httptest.ResponseRecorder {
		t.Helper()
		response := requestWithHeaders(t, router, http.MethodGet, path, nil, auth)
		if response.Code != expected {
			t.Fatalf("GET %s returned %d, expected %d: %s", path, response.Code, expected, response.Body.String())
		}
		return response
	}
	const privateA, privateB = "original A project prompt", "first B project prompt"
	role := domain.AgentDefinition{ID: "history-scoped-agent", Name: "History fixture", ProjectID: projectA, Prompt: privateA, Version: 1}
	if err := writerAssets.PutAgent(role); err != nil {
		t.Fatal(err)
	}
	role.Prompt, role.Version = "current A project prompt", 2
	if err := writerAssets.PutAgent(role); err != nil {
		t.Fatal(err)
	}
	path := "/api/agents/" + role.ID + "/revisions"
	var listA []domain.DefinitionRevision
	result := get(path, authA, http.StatusOK)
	if err := json.Unmarshal(result.Body.Bytes(), &listA); err != nil || len(listA) != 1 || listA[0].Version != 1 ||
		!bytes.Contains(listA[0].Payload, []byte(privateA)) {
		t.Fatalf("A viewer could not read its original role history: %v", err)
	}
	revisionA := path + "/" + listA[0].ID
	var detail domain.DefinitionRevision
	result = get(revisionA, authA, http.StatusOK)
	if err := json.Unmarshal(result.Body.Bytes(), &detail); err != nil || detail.ID != listA[0].ID || !bytes.Contains(detail.Payload, []byte(privateA)) {
		t.Fatalf("authorized detail differs from the actual A revision: %v", err)
	}
	get(path, outsider, http.StatusForbidden)
	get(revisionA, outsider, http.StatusForbidden)
	get(revisionA, authB, http.StatusForbidden)
	probe.beforeRevisionRead = func(authorized domain.AgentDefinition) error {
		if authorized.ProjectID != projectA || authorized.ID != role.ID {
			t.Fatal("race hook did not receive the exact authorized A role")
		}
		role.ProjectID, role.Prompt, role.Version = projectB, privateB, 3
		return writerAssets.PutAgent(role)
	}
	conflict := get(revisionA, authA, http.StatusConflict)
	var errorBody map[string]json.RawMessage
	if err := json.Unmarshal(conflict.Body.Bytes(), &errorBody); err != nil || len(errorBody) != 1 || errorBody["error"] == nil || probe.beforeRevisionRead != nil {
		t.Fatalf("stale authorization exposed revision data or skipped the race: %s", conflict.Body.String())
	}
	get(path, authA, http.StatusForbidden)
	get(revisionA, authA, http.StatusForbidden)
	get(revisionA, authB, http.StatusNotFound)
	role.Prompt, role.Version = "current B project prompt", 4
	if err := writerAssets.PutAgent(role); err != nil {
		t.Fatal(err)
	}
	var listB []domain.DefinitionRevision
	result = get(path, authB, http.StatusOK)
	if err := json.Unmarshal(result.Body.Bytes(), &listB); err != nil || len(listB) != 1 || listB[0].Version != 3 || listB[0].ID == listA[0].ID ||
		!bytes.Contains(listB[0].Payload, []byte(privateB)) || bytes.Contains(result.Body.Bytes(), []byte(privateA)) {
		t.Fatalf("B's list contained the wrong project history: %v", err)
	}
	result = get(path+"/"+listB[0].ID, authB, http.StatusOK)
	if err := json.Unmarshal(result.Body.Bytes(), &detail); err != nil || detail.ID != listB[0].ID || !bytes.Contains(detail.Payload, []byte(privateB)) {
		t.Fatalf("B's detail did not contain its own history: %v", err)
	}
}
