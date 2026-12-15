// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/gitegress"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestAssistantChatRegistersDeliveryInSelectedStore(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "selected-conversation-delivery-test-secret")
	fixture, actor := workbenchFixture(t)
	app := fixture.repo
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)

	const project, workspace, session = "workbench", "delivery-store-workspace", "delivery-store-session"
	issue := domain.Issue{ID: "delivery-store-requirement", ProjectID: project, Title: "修复登录页", Status: "todo"}
	for _, store := range []*repo.Store{app, selected} {
		if err := store.PutIssue(issue); err != nil {
			t.Fatal(err)
		}
	}
	if err := app.PutUser(domain.User{LoginName: "delivery-store-outsider"}); err != nil {
		t.Fatal(err)
	}
	outsider, found := app.UserByLoginName("delivery-store-outsider")
	if !found {
		t.Fatal("outsider missing")
	}
	run := domain.Run{
		ID: workspace, Kind: domain.RunKindWorkspace, WorkflowID: domain.ConversationWorkspaceWorkflowID,
		Status: "waiting", WorkflowSnapshot: domain.WorkflowDefinition{ID: domain.ConversationWorkspaceWorkflowID},
		ExecutionContext: domain.TelemetryContext{ProjectID: project, IssueID: issue.ID, ResponsibleUserID: actor.ID},
		Nodes:            map[string]*domain.NodeRun{},
	}
	if err := app.PutRun(run); err != nil {
		t.Fatal(err)
	}
	if err := app.PutAssistantSession(actor.ID, domain.AssistantSession{
		ID: session, Title: "修复登录页", TitleEdited: true, ProjectID: project, WorkspaceRunID: workspace, IssueID: issue.ID,
	}); err != nil {
		t.Fatal(err)
	}
	if err := app.SaveGitHTTPCredential(actor.ID, "", domain.GitHTTPCredentialSecret{
		GitHTTPCredential: domain.GitHTTPCredential{Host: "github.com", Platform: domain.GitPlatformGitHub, Name: "Fixture"},
		Token:             "fixture-github-token",
	}); err != nil {
		t.Fatal(err)
	}
	if err := selected.EnsureMRDeliveryState("github:example/web", 9, "https://github.com/example/web/pull/9", "already-tracked"); err != nil {
		t.Fatal(err)
	}

	en := engine.New(app, runtime.NewManager(t.TempDir()))
	checkout := filepath.Join(en.RunWorkspace(workspace), "web")
	if err := os.MkdirAll(checkout, 0o700); err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("git", append([]string{"-C", checkout, "-c", "user.name=t", "-c", "user.email=t@example.test"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q")
	git("commit", "-q", "--allow-empty", "-m", "test fixture")
	git("remote", "add", "origin", "https://github.com/example/web.git")
	head := git("rev-parse", "HEAD")
	created := time.Now().Add(time.Minute).UTC().Format(time.RFC3339)
	github := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Authorization") != "Bearer fixture-github-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch req.URL.Path {
		case "/user":
			fmt.Fprint(w, `{"login":"fixture-user"}`)
		case "/repos/example/web/pulls":
			fmt.Fprintf(w, `[
				{"number":10,"html_url":"https://github.com/example/web/pull/10","title":"修复登录页","state":"open","created_at":%[1]q,"user":{"login":"fixture-user"},"head":{"sha":%[2]q},"base":{"ref":"main"}},
				{"number":9,"html_url":"https://github.com/example/web/pull/9","title":"Already tracked","state":"open","created_at":%[1]q,"user":{"login":"fixture-user"},"head":{"sha":%[2]q},"base":{"ref":"main"}}
			]`, created, head)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(github.Close)
	base, transport := githubAPIBase, gitHostClient
	githubAPIBase, gitHostClient = github.URL, func(gitegress.HTTPSHostLookup) *http.Client { return github.Client() }
	t.Cleanup(func() { githubAPIBase, gitHostClient = base, transport })

	bg := &Background{executionStorage: ExecutionHTTPStorage{ConversationDeliveries: selected.DeliveryRepo}}
	router := newWithNotifications(app, en, tracker.NewService(), "", "", notification.New(app), bg,
		func(h *assistantHandlers, _ *runsHandlers) {
			h.titleSummary = fixture.titleSummary
			h.generate = func(ctx context.Context, _ string, _ domain.User) (string, error) {
				agentToolSessions.mu.Lock()
				var turn *AgentToolSession
				for _, candidate := range agentToolSessions.sessions {
					if candidate.ctx == ctx {
						turn = candidate
						break
					}
				}
				agentToolSessions.mu.Unlock()
				if turn == nil || turn.conversationWorkspace() != workspace {
					t.Fatal("HTTP chat turn did not load its saved workspace")
				}
				turn.rememberGitCredential("github.com", domain.GitPlatformGitHub, domain.GitTokenHTTPUser, "fixture-github-token")
				return `{"message":"已修复登录页","drafts":[]}`, nil
			}
		})
	call := func(user domain.User, status int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/assistant/chat", strings.NewReader(
			`{"sessionId":"delivery-store-session","projectId":"workbench","messages":[{"role":"user","content":"请修复登录页"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", "http://"+req.Host)
		token, err := auth.NewClientFromEnv().SignUser(domainUserToAuth(user))
		if err != nil {
			t.Fatal(err)
		}
		req.AddCookie(&http.Cookie{Name: authCookieName, Value: token})
		response := httptest.NewRecorder()
		router.ServeHTTP(response, req)
		if response.Code != status {
			t.Fatalf("chat returned %d, want %d: %s", response.Code, status, response.Body)
		}
		return response
	}
	call(outsider, http.StatusForbidden)
	res := call(actor, http.StatusOK)
	var reply assistantReply
	if err := json.Unmarshal(res.Body.Bytes(), &reply); err != nil || !strings.Contains(reply.Message, "PR #10") || strings.Contains(reply.Message, "PR #9") {
		t.Fatalf("response did not report only the newly registered pull request: %s, %v", res.Body, err)
	}
	keys := []domain.MRDeliveryKey{{Project: "github:example/web", IID: 9}, {Project: "github:example/web", IID: 10}}
	states, err := selected.LookupMRDeliveryStates(t.Context(), keys)
	saved, ok := selected.Issue(issue.ID)
	if err != nil || states[keys[0]].IssueID != "already-tracked" || states[keys[1]].IssueID != issue.ID ||
		states[keys[1]].RegisteredBy != actor.ID || !ok || saved.Status != "in_review" ||
		!saved.HasDeliveryMR("https://github.com/example/web/pull/10") {
		t.Fatalf("selected delivery store did not persist the authorized turn: %+v, %+v, %v", states, saved, err)
	}
	if states := app.MRDeliveryStatesMap(keys); len(states) != 0 {
		t.Fatalf("turn wrote tracking state through the application SQL store: %+v", states)
	}
	if saved, ok := app.Issue(issue.ID); !ok || saved.Status != "todo" || len(saved.DeliveryMRList()) != 0 {
		t.Fatalf("turn wrote the delivery issue through the application SQL store: %+v", saved)
	}
}
