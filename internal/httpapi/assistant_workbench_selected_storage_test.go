// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestAssistantWorkbenchUsesSelectedAccountStorage(t *testing.T) {
	testAssistantWorkbenchUsesSelectedAccountStorage(t, cvAStore(t))
}

func TestMySQLAssistantWorkbenchUsesSelectedAccountStorage(t *testing.T) {
	t.Setenv("AGENTFLOW_TEST_MYSQL_DSN", os.Getenv("MANTIS_TEST_MYSQL_ASSISTANT_WORKBENCH_DSN"))
	testAssistantWorkbenchUsesSelectedAccountStorage(t, openSelectedMySQLFixture(t))
}

func TestPostgresAssistantWorkbenchUsesSelectedAccountStorage(t *testing.T) {
	t.Setenv("MANTIS_EXECUTION_TEST_POSTGRES_CATALOG_DSN", os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_ASSISTANT_WORKBENCH_DSN"))
	testAssistantWorkbenchUsesSelectedAccountStorage(t, openSelectedPostgresFixture(t))
}

func testAssistantWorkbenchUsesSelectedAccountStorage(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "assistant-workbench-selected-storage-test")
	primary := cvAStore(t)
	user := domain.User{ID: 4731, LoginName: "selected-workbench-owner"}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	const (
		sessionID = "workbench-authority-shared-id"
		contextID = "workbench-authority-context"
		taskID    = "workbench-authority-task"
		projectID = "workbench-authority-project"
		base      = "/api/assistant/sessions/"
		tasks     = "/api/assistant/tasks"
	)
	for _, fixture := range []struct {
		store *repo.Store
		realm string
	}{
		{primary, "primary"},
		{selected, "selected"},
	} {
		must(fixture.store.PutUser(domain.User{ID: user.ID, LoginName: fixture.realm + "-workbench-owner"}))
		must(fixture.store.PutProject(domain.Project{ID: projectID, Name: "Workbench authority", OwnerID: user.ID}))
		must(fixture.store.PutAssistantSession(user.ID, domain.AssistantSession{
			ID: sessionID, Title: fixture.realm + " session",
			Messages: []domain.AssistantMessage{{Role: "user", Content: fixture.realm + " transcript"}},
		}))
		must(fixture.store.PutAssistantSession(user.ID, domain.AssistantSession{
			ID: contextID, Title: fixture.realm + " context", IssueID: fixture.realm + "-issue", ProjectID: projectID,
			SandboxProfileID: fixture.realm + "-sandbox", ProjectCredentialIDs: []string{fixture.realm + "-credential"},
		}))
		generation := domain.AssistantGeneration{
			ID: fixture.realm + "-generation", SessionID: sessionID, UserID: user.ID,
			ActorID: user.ID, Status: "running", StartedAt: time.Now(),
		}
		must(fixture.store.BeginAssistantGeneration(generation))
		must(fixture.store.CreateNativeApproval(user.ID, sessionID, "phase", domain.AssistantNativeApproval{
			ID: fixture.realm + "-approval", GenerationID: generation.ID, ActorID: user.ID,
			Tool: "fixture", Input: json.RawMessage(`{"operation":"fixture"}`),
		}))
		_, err := fixture.store.SaveAssistantTaskDefinition(user.ID, domain.AssistantTask{
			ID: taskID, Name: fixture.realm + " task", Prompt: "inspect fixture", IntervalSec: 60,
		})
		must(err)
	}
	must(primary.PutAssistantSession(user.ID, domain.AssistantSession{ID: "workbench-primary-only", Title: "primary only"}))
	router, background := NewWithNotificationsAndBackground(t.Context(), primary,
		engine.New(primary, runtime.NewManager(t.TempDir())), tracker.NewService(), "", "", notification.New(primary),
		BackgroundOptions{ExecutionStorage: ExecutionHTTPStorage{Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo}})
	t.Cleanup(background.Stop)

	t.Run("private history", func(t *testing.T) {
		got := requestJSONAuthed[domain.AssistantSession](t, router, user, http.MethodGet, base+sessionID, nil, http.StatusOK)
		if got.Title != "selected session" || len(got.Messages) != 1 || got.Messages[0].Content != "selected transcript" {
			t.Error("the selected account received a conversation from another database")
		}
		requestJSONAuthed[map[string]any](t, router, user, http.MethodGet, base+"workbench-primary-only", nil, http.StatusNotFound)
		requestJSONAuthed[map[string]any](t, router, user, http.MethodPut, base+sessionID+"/title",
			map[string]string{"title": "renamed selected session"}, http.StatusOK)
		other, _ := primary.AssistantSession(user.ID, sessionID)
		changed, _ := selected.AssistantSession(user.ID, sessionID)
		if other.Title != "primary session" || changed.Title != "renamed selected session" {
			t.Error("renaming reached the wrong database")
		}
	})
	t.Run("generation and native approval", func(t *testing.T) {
		got := requestJSONAuthed[domain.AssistantGeneration](t, router, user, http.MethodGet, base+sessionID+"/generation", nil, http.StatusOK)
		if got.ID != "selected-generation" {
			t.Error("the selected account received a generation from another database")
		}
		pending := requestJSONAuthed[[]domain.AssistantNativeApproval](t, router, user, http.MethodGet, base+sessionID+"/native-approvals", nil, http.StatusOK)
		if len(pending) != 1 || pending[0].ID != "selected-approval" {
			t.Error("the selected account received a native approval from another database")
		}
		requestJSONAuthed[map[string]any](t, router, user, http.MethodPost, base+sessionID+"/native-approvals/selected-approval",
			map[string]string{"decision": "deny"}, http.StatusOK)
		other, _ := primary.NativeApproval(user.ID, sessionID, "primary-approval")
		changed, _ := selected.NativeApproval(user.ID, sessionID, "selected-approval")
		if other.Decision != "pending" || changed.Decision != "deny" {
			t.Error("the native approval decision reached the wrong database")
		}
	})
	t.Run("personal scheduled tasks", func(t *testing.T) {
		items := requestJSONAuthed[[]domain.AssistantTask](t, router, user, http.MethodGet, tasks, nil, http.StatusOK)
		if len(items) != 1 || items[0].Name != "selected task" {
			t.Error("the selected account received a schedule from another database")
		}
		created := requestJSONAuthed[domain.AssistantTask](t, router, user, http.MethodPut, tasks,
			domain.AssistantTask{Name: "new selected task", ProjectID: projectID, Prompt: "inspect fixture", IntervalSec: 60}, http.StatusOK)
		if _, found := primary.AssistantTask(user.ID, created.ID); found {
			t.Error("creating a personal task wrote to another database")
		}
		if _, found := selected.AssistantTask(user.ID, created.ID); !found {
			t.Error("the selected database did not receive the personal task")
		}
	})
	t.Run("session settings", func(t *testing.T) {
		requestJSONAuthed[domain.AssistantSession](t, router, user, http.MethodPut, base+contextID+"/sandbox",
			map[string]string{"sandboxProfileId": ""}, http.StatusOK)
		requestJSONAuthed[domain.AssistantSession](t, router, user, http.MethodPut, base+contextID+"/project-credentials",
			map[string][]string{"projectCredentialIds": {}}, http.StatusOK)
		other, _ := primary.AssistantSession(user.ID, contextID)
		changed, _ := selected.AssistantSession(user.ID, contextID)
		if other.SandboxProfileID != "primary-sandbox" || len(other.ProjectCredentialIDs) != 1 ||
			changed.SandboxProfileID != "" || len(changed.ProjectCredentialIDs) != 0 {
			t.Error("updating session settings reached the wrong database")
		}
	})
	t.Run("session issue binding", func(t *testing.T) {
		current, _ := selected.AssistantSession(user.ID, contextID)
		got := requestJSONAuthed[domain.AssistantSession](t, router, user, http.MethodPut, base+contextID+"/issue",
			map[string]any{"issueId": "", "updatedAt": current.UpdatedAt}, http.StatusOK)
		other, _ := primary.AssistantSession(user.ID, contextID)
		changed, _ := selected.AssistantSession(user.ID, contextID)
		if got.IssueID != "" || other.IssueID != "primary-issue" || changed.IssueID != "" {
			t.Error("clearing the issue binding reached the wrong database")
		}
	})
}
