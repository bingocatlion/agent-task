// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestAssistantHistoryRoutesUseSelectedStorage(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "assistant-history-route-test-secret")
	fixture, owner := workbenchFixture(t)
	application := fixture.repo
	if err := application.PutUser(domain.User{LoginName: "history-route-outsider"}); err != nil {
		t.Fatal(err)
	}
	outsider, found := application.UserByLoginName("history-route-outsider")
	if !found {
		t.Fatal("test outsider was not created")
	}
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	const privateID, projectID = "history-route-private", "history-route-project"
	const selectedTitle, otherTitle = "Selected store", "General repo store"
	if err := application.PutAssistantSession(owner.ID, domain.AssistantSession{ID: privateID, Title: otherTitle}); err != nil {
		t.Fatal(err)
	}
	for _, item := range []domain.AssistantSession{
		{ID: privateID, Title: selectedTitle, Messages: []domain.AssistantMessage{{Role: "user", Content: "Selected transcript"}}},
		{ID: projectID, Title: "Linked project history", ProjectID: "workbench", Messages: []domain.AssistantMessage{{Role: "user", Content: "Project transcript"}}},
	} {
		if err := selected.PutAssistantSession(owner.ID, item); err != nil {
			t.Fatal(err)
		}
	}
	en := engine.New(application, runtime.NewManager(t.TempDir()))
	server := newWithNotifications(application, en, tracker.NewService(), "", "", notification.New(application), nil,
		func(h *assistantHandlers, _ *runsHandlers) {
			if h.historyStore != application.AssistantRepo {
				t.Fatal("normal server assembly did not inject the SQL history adapter")
			}
			h.historyStore = selected.AssistantRepo
		})
	call := func(user domain.User, method, path, body string, want int, result any) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", "http://"+req.Host)
		token, err := auth.NewClientFromEnv().SignUser(domainUserToAuth(user))
		if err != nil {
			t.Fatal(err)
		}
		req.AddCookie(&http.Cookie{Name: authCookieName, Value: token})
		response := httptest.NewRecorder()
		server.ServeHTTP(response, req)
		if response.Code != want {
			t.Fatalf("%s %s for %s returned %d, want %d: %s", method, path, user.LoginName, response.Code, want, response.Body)
		}
		if result != nil {
			if err := json.Unmarshal(response.Body.Bytes(), result); err != nil {
				t.Fatal(err)
			}
		}
	}
	const base = "/api/assistant/sessions"
	var item domain.AssistantSession
	call(owner, http.MethodGet, base+"/"+privateID+"?view=recent", "", http.StatusOK, &item)
	if item.Title != selectedTitle || len(item.Messages) != 1 || item.Messages[0].Content != "Selected transcript" {
		t.Fatalf("recent transcript bypassed the selected adapter: %+v", item)
	}
	call(outsider, http.MethodGet, base+"/"+privateID, "", http.StatusNotFound, nil)
	var linked readOnlyConversation
	call(outsider, http.MethodGet, base+"/"+projectID, "", http.StatusOK, &linked)
	if !linked.ReadOnly || linked.ProjectName != "Workbench" || len(linked.Messages) != 1 || linked.Messages[0].Content != "Project transcript" {
		t.Fatalf("link-only access lost project ownership or the selected transcript: %+v", linked)
	}
	call(outsider, http.MethodPut, base+"/"+projectID+"/title", `{"title":"Unauthorized title"}`, http.StatusForbidden, nil)
	call(owner, http.MethodPut, base+"/"+privateID+"/title", `{"title":"Selected store renamed"}`, http.StatusOK, nil)
	renamed, found := selected.AssistantSession(owner.ID, privateID)
	other, otherFound := application.AssistantSession(owner.ID, privateID)
	if !found || renamed.Title != "Selected store renamed" || !renamed.TitleEdited || !otherFound || other.Title != otherTitle {
		t.Fatalf("rename did not write exclusively to the selected adapter: selected=%+v general=%+v", renamed, other)
	}
}
