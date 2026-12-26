// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/knowledge"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func TestKnowledgeSessionUsageReadsSelectedHistoryAndIssue(t *testing.T) {
	fixture, owner := workbenchFixture(t)
	legacy := fixture.repo
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	const projectID, issueID, sessionID = "workbench", "knowledge-issue", "knowledge-session"
	for _, id := range []string{projectID, "unrelated-project"} {
		if err := selected.PutProject(domain.Project{ID: id, Name: id, OwnerID: owner.ID}); err != nil {
			t.Fatal(err)
		}
	}
	for _, row := range []struct {
		store *repo.Store
		label string
	}{
		{legacy, "legacy"},
		{selected, "selected"},
	} {
		if err := row.store.PutIssue(domain.Issue{ID: issueID, ProjectID: projectID, Title: row.label + " issue", Status: "todo"}); err != nil {
			t.Fatal(err)
		}
		history := domain.AssistantSession{ID: sessionID, ProjectID: projectID, IssueID: issueID, Source: "scheduled", Title: row.label + " session", TitleEdited: true}
		if err := row.store.PutAssistantSession(owner.ID, history); err != nil {
			t.Fatal(err)
		}
	}
	h := &agentToolGateway{deps: &deps{repo: legacy, historyStore: selected.AssistantRepo, issueStore: selected.IssuesRepo}}
	session := &AgentToolSession{
		Mode: AgentToolAssistant, UserID: owner.ID + 1000, ChatOwnerID: owner.ID,
		ChatSessionID: sessionID, ProjectID: projectID,
	}
	caller := h.buildSessionUsageCaller(session)
	if caller.SessionTitle != "selected session" || caller.IssueID != issueID || caller.IssueTitle != "selected issue" ||
		caller.ProjectID != projectID || caller.Kind != domain.KnowledgeCallerScheduled {
		t.Fatalf("usage attribution ignored the selected history, issue, or original owner: %+v", caller)
	}

	if _, err := selected.PatchIssue(issueID, func(issue *domain.Issue) error {
		issue.ProjectID = "unrelated-project"
		issue.Title = "moved issue title"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	caller = h.buildSessionUsageCaller(session)
	if caller.IssueTitle != "" || caller.ProjectID != projectID || caller.SessionTitle != "selected session" {
		t.Fatalf("usage attribution used a moved issue or fell back to legacy: %+v", caller)
	}

	const missingID = "legacy-only-knowledge-session"
	if err := legacy.PutAssistantSession(owner.ID, domain.AssistantSession{ID: missingID, ProjectID: projectID, Title: "legacy only"}); err != nil {
		t.Fatal(err)
	}
	session.ChatSessionID = missingID
	session.turnMessages = []domain.AssistantMessage{
		{Role: "assistant", Content: "Previous reply"},
		{Role: "user", Content: strings.Repeat("字", 38)},
	}
	caller = h.buildSessionUsageCaller(session)
	if caller.SessionTitle != strings.Repeat("字", 36)+"…" || caller.Kind != domain.KnowledgeCallerChat || caller.IssueID != "" {
		t.Fatalf("missing history did not retain the authorized turn preview: %+v", caller)
	}
}

func TestKnowledgeProxyUsesSelectedRunAttemptAndAsset(t *testing.T) {
	fixture, actor := workbenchFixture(t)
	legacy := fixture.repo
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	const projectID, runID, roleID, nodeID = "workbench", "knowledge-selected-run", "knowledge-role", "read-node"
	if err := selected.PutProject(domain.Project{ID: projectID, Name: projectID, OwnerID: actor.ID}); err != nil {
		t.Fatal(err)
	}
	for index, row := range []struct {
		store *repo.Store
		label string
	}{
		{legacy, "legacy"},
		{selected, "selected"},
	} {
		if err := row.store.PutAgent(domain.AgentDefinition{ID: roleID, ProjectID: projectID, Name: row.label + " role"}); err != nil {
			t.Fatal(err)
		}
		run := domain.Run{
			ID: runID, WorkflowID: "knowledge-workflow", Status: "running",
			ExecutionContext: domain.TelemetryContext{ProjectID: projectID, ResponsibleUserID: actor.ID},
			WorkflowSnapshot: domain.WorkflowDefinition{ID: "knowledge-workflow", Name: row.label + " workflow",
				Nodes: []domain.WorkflowNode{{ID: nodeID, Name: row.label + " node", AgentID: roleID}}},
			Nodes: map[string]*domain.NodeRun{nodeID: {NodeID: nodeID, Status: "running", Attempt: index + 1}},
		}
		if err := row.store.PutRun(run); err != nil {
			t.Fatal(err)
		}
	}
	h := &knowledgeHandlers{deps: &deps{repo: legacy, runStateReader: selected.RunsRepo, assetCatalog: selected.CatalogRepo}}
	claims := knowledge.ProxyClaims{
		RunID: runID, NodeID: nodeID, Attempt: 1, ProjectID: projectID, UserID: actor.ID,
		Ref: &domain.KnowledgeRef{ConnectorID: "fixture-knowledge", Mode: "all"},
	}
	ping := func(claims knowledge.ProxyClaims, want int) {
		t.Helper()
		token, err := knowledge.SignProxyToken(claims, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		response := httptest.NewRecorder()
		gc, _ := gin.CreateTestContext(response)
		gc.Request = httptest.NewRequest(http.MethodPost, knowledge.ProxyPath, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		gc.Request.Header.Set("Authorization", "Bearer "+token)
		h.proxyMCP(gc)
		if response.Code != want {
			t.Fatalf("attempt %d returned %d, want %d: %s", claims.Attempt, response.Code, want, response.Body.String())
		}
		if want == http.StatusOK {
			var reply agentToolRPCResponse
			if err := json.Unmarshal(response.Body.Bytes(), &reply); err != nil || reply.Error != nil || reply.Result == nil {
				t.Fatalf("selected attempt did not receive a valid proxy reply: %s", response.Body.String())
			}
		}
	}
	ping(claims, http.StatusForbidden)
	claims.Attempt = 2
	ping(claims, http.StatusOK)
	h.runStateReader, h.runHTTP = nil, selected.RunsRepo
	ping(claims, http.StatusOK)
	run, found := selected.RunState(runID)
	if !found {
		t.Fatal("selected Run is missing")
	}
	caller := h.buildSOPUsageCaller(claims, run)
	if caller.WorkflowName != "selected workflow" || caller.NodeName != "selected node" ||
		caller.AgentID != roleID || caller.AgentName != "selected role" {
		t.Fatalf("native usage evidence came from the wrong workflow or asset catalog: %+v", caller)
	}
}
