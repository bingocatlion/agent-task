// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func TestAssistantPlatformReadsRunControlFromSelectedStorage(t *testing.T) {
	h, actor := workbenchFixture(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	const projectID, otherProjectID = "workbench", "another-project"
	for _, row := range []struct {
		store     *repo.Store
		id        string
		projectID string
	}{
		{selected, "selected-run", projectID},
		{h.repo, "moved-run", projectID},
		{selected, "moved-run", otherProjectID},
		{h.repo, "old-run", projectID},
	} {
		if err := row.store.PutRun(domain.Run{
			ID: row.id, WorkflowID: "implementation", Status: "running",
			ExecutionContext: domain.TelemetryContext{ProjectID: row.projectID, ResponsibleUserID: actor.ID},
		}); err != nil {
			t.Fatal(err)
		}
	}
	h.runHTTP, h.runAccess = selected.RunsRepo, selected.RunsRepo
	api := gin.New()
	runs := &runsHandlers{deps: h.deps}
	api.GET("/api/runs/:id/control", runs.runControl)
	h.api = api
	invoke := func(ctx context.Context, id string) (string, error) {
		return h.callAssistantPlatform(ctx, actor, projectID, assistantMCPCall{
			Tool: "runs_control_get", Path: map[string]any{"id": id},
		})
	}

	ctx := context.Background()
	raw, err := invoke(ctx, "selected-run")
	var control struct {
		RunID, ProjectID, Status string
	}
	if err != nil || json.Unmarshal([]byte(raw), &control) != nil ||
		control.RunID != "selected-run" || control.ProjectID != projectID || control.Status != "running" {
		t.Fatalf("unexpected control result: %s, %v", raw, err)
	}
	for _, id := range []string{"moved-run", "old-run"} {
		if _, err := invoke(ctx, id); err == nil || !strings.Contains(err.Error(), "当前项目") {
			t.Fatalf("selected storage did not constrain run %s: %v", id, err)
		}
	}
	ctx = context.WithValue(ctx, assistantControlScopeKey{}, assistantControlScope{RunID: "different-session-run"})
	if _, err := invoke(ctx, "selected-run"); err == nil || !strings.Contains(err.Error(), "当前会话") {
		t.Fatalf("assistant turn escaped its bound run: %v", err)
	}
}

func TestMainBotWorkspaceAndBrowserUseSelectedRunStorage(t *testing.T) {
	h, actor := workbenchFixture(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	const projectID, otherProjectID = "workbench", "another-project"
	for _, seed := range []struct {
		store   *repo.Store
		id      string
		project string
	}{
		{selected, "selected-workspace", projectID},
		{selected, "moved-workspace", projectID},
		{h.repo, "moved-workspace", otherProjectID},
		{h.repo, "legacy-workspace", projectID},
	} {
		if err := seed.store.PutRun(domain.Run{
			ID: seed.id, WorkflowID: "implementation", Status: "running",
			ExecutionContext: domain.TelemetryContext{ProjectID: seed.project, ResponsibleUserID: actor.ID},
		}); err != nil {
			t.Fatal(err)
		}
	}
	h.runHTTP, h.runAccess = selected.RunsRepo, selected.RunsRepo
	gateway := &agentToolGateway{deps: h.deps}
	api := gin.New()
	var requests []string
	api.GET("/api/runs/:id/workspace/tree", func(c *gin.Context) {
		requests = append(requests, c.Param("id")+"/tree")
		c.JSON(200, gin.H{"entries": []string{}})
	})
	api.POST("/api/runs/:id/browser", func(c *gin.Context) {
		requests = append(requests, c.Param("id")+"/browser")
		c.JSON(200, domain.BrowserState{Available: true})
	})
	gateway.api = api
	for _, tc := range []struct {
		id      string
		allowed bool
	}{
		{"selected-workspace", true},
		{"moved-workspace", true},
		{"legacy-workspace", false},
	} {
		t.Run(tc.id, func(t *testing.T) {
			requests = nil
			session := &AgentToolSession{
				Mode: AgentToolAssistant, RunID: tc.id, ProjectID: projectID,
				UserID: actor.ID, User: actor,
			}
			ctx := context.Background()
			_, treeErr := gateway.callMainBotWorkspace(ctx, session, "workbench_workspace_tree", nil)
			browser, browserErr := gateway.callMainBotBrowser(ctx, session, mainBotBrowserPrefix+"snapshot", nil)
			if !tc.allowed {
				if !errors.Is(treeErr, errAgentToolForbidden) || !errors.Is(browserErr, errAgentToolForbidden) || len(requests) != 0 {
					t.Fatalf("legacy run reached a workspace endpoint: tree=%v browser=%v requests=%v", treeErr, browserErr, requests)
				}
				return
			}
			if treeErr != nil || browserErr != nil || browser["isError"] == true ||
				len(requests) != 2 || requests[0] != tc.id+"/tree" || requests[1] != tc.id+"/browser" {
				t.Fatalf("selected workspace was unavailable: tree=%v browser=%v result=%v requests=%v", treeErr, browserErr, browser, requests)
			}
		})
	}
}

func TestAssistantPlatformMergesIssueEditsFromSelectedStorage(t *testing.T) {
	h, actor := workbenchFixture(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	const projectID, otherProjectID, issueID = "workbench", "another-project", "selected-issue"
	for _, id := range []string{projectID, otherProjectID} {
		if err := selected.PutProject(domain.Project{ID: id, Name: id, OwnerID: actor.ID}); err != nil {
			t.Fatal(err)
		}
	}
	for _, seed := range []struct {
		store   *repo.Store
		id      string
		project string
		title   string
	}{
		{h.repo, issueID, projectID, "Legacy title"},
		{selected, issueID, projectID, "Selected title"},
		{h.repo, "legacy-only", projectID, "Legacy-only title"},
		{selected, "foreign-issue", otherProjectID, "Foreign title"},
	} {
		if err := seed.store.PutIssue(domain.Issue{
			ID: seed.id, ProjectID: seed.project, Title: seed.title, Status: "todo",
		}); err != nil {
			t.Fatal(err)
		}
	}
	h.issueStore, h.projectAccess = selected.IssuesRepo, selected.ProjectsRepo
	api := gin.New()
	issues := &issuesHandlers{deps: h.deps}
	moveBeforeHTTP := false
	api.PUT("/api/issues", func(c *gin.Context) {
		if moveBeforeHTTP {
			if _, err := selected.PatchIssue(issueID, func(issue *domain.Issue) error {
				issue.ProjectID = otherProjectID
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		issues.issues(c)
	})
	h.api = api
	ctx := withAssistantExecMode(context.Background(), assistantExecMode{AutoWrite: true})
	save := func(id string, body map[string]any) error {
		_, err := h.callAssistantPlatform(ctx, actor, projectID, assistantMCPCall{
			Tool: "issues_save", Path: map[string]any{"id": id}, Body: body,
		})
		return err
	}
	if err := save(issueID, map[string]any{"status": "backlog"}); err != nil {
		t.Fatal(err)
	}
	got, found := selected.Issue(issueID)
	old, _ := h.repo.Issue(issueID)
	if !found || got.Title != "Selected title" || got.Status != "backlog" || old.Title != "Legacy title" || old.Status != "todo" {
		t.Fatalf("partial edit used the wrong store: selected=%+v legacy=%+v", got, old)
	}
	if err := save("legacy-only", map[string]any{"status": "backlog"}); err == nil {
		t.Fatal("legacy-only issue supplied content for an edit")
	}
	if err := save("foreign-issue", map[string]any{"title": "Overwritten"}); !errors.Is(err, issuestore.ErrIssueEditForbidden) {
		t.Fatalf("foreign issue reached the API: %v", err)
	}
	if err := save(issueID, map[string]any{"projectId": otherProjectID}); !errors.Is(err, issuestore.ErrIssueEditForbidden) {
		t.Fatalf("assistant issue project changed through its patch: %v", err)
	}
	moveBeforeHTTP = true
	if err := save(issueID, map[string]any{"title": "Overwritten after move"}); err == nil {
		t.Fatal("assistant write allowed after its issue moved projects")
	}
	got, _ = selected.Issue(issueID)
	if got.ProjectID != otherProjectID || got.Title != "Selected title" {
		t.Fatalf("write changed the issue after it moved: %+v", got)
	}
}
