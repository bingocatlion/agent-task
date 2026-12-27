// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func TestScheduledTurnUsesSelectedAccountAndConversation(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	primary, selected := cvAStore(t), cvAStore(t)
	const projectID, sessionID, jobID = "selected-schedule-project", "selected-fixed-chat", "selected-schedule-job"
	const model = "codex:fixture-scheduled-model"
	user := domain.User{ID: 731, StaffID: 734, LoginName: "selected-schedule-owner"}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(primary.PutUser(user))
	must(selected.PutUser(user))
	_, err := selected.UpdateUserCredentials(user.ID, repo.UserCredentialUpdate{CodexAPIKey: "fixture-selected-schedule-key"})
	must(err)
	must(selected.PutProject(domain.Project{ID: projectID, Name: "Selected schedule", OwnerID: user.ID}))
	for store, text := range map[*repo.Store]string{primary: "legacy transcript", selected: "selected transcript"} {
		must(store.PutAssistantSession(user.ID, domain.AssistantSession{ID: sessionID, Title: "Pinned schedule", ProjectID: projectID,
			Source: domain.AssistantSourceScheduled, TaskID: jobID, Model: model, Executor: "codex",
			Messages: []domain.AssistantMessage{{Role: "user", Content: "previous prompt"}, {Role: "assistant", Content: text}},
		}))
	}
	machine := domain.Runner{ID: "selected-runner", OwnerUserID: user.ID, Status: domain.RunnerStatusOnline,
		RunnerVersion: domain.RunnerVersionCLISettings, Runtimes: []domain.RunnerRuntime{
			{Provider: "codex", Status: domain.RuntimeStatusOnline, AuthMode: domain.RuntimeAuthLocal},
		}}
	must(selected.PutRunner(machine))
	must(selected.SetRunnerSharedProjects(machine.ID, user.ID, []string{projectID}))
	must(selected.SetDefaultRunner(user.ID, machine.ID, time.Now()))
	d := &deps{repo: primary, historyStore: selected.AssistantRepo, generationStore: selected.AssistantRepo,
		scheduledTasks: selected.AssistantRepo, runnerTeamStore: selected.RunnersRepo}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Accounts: selected.UsersRepo}.configure(d)
	h := &assistantHandlers{deps: d, generate: func(_ context.Context, prompt string, actor domain.User) (string, error) {
		if actor.ID != user.ID || actor.CodexAPIKey != "fixture-selected-schedule-key" {
			t.Error("scheduled turn did not use the selected account credentials")
		}
		if !strings.Contains(prompt, "selected transcript") || strings.Contains(prompt, "legacy transcript") {
			t.Error("scheduled turn did not resume the selected transcript")
		}
		return "selected result\n\n```notification\n{\"title\":\"T\",\"summary\":\"S\",\"body\":\"B\"}\n```", nil
	}}
	router := gin.New()
	router.PUT("/api/assistant/tasks", h.putTask)
	t.Run("save task in selected project", func(t *testing.T) {
		created := requestJSONAuthed[assistantTask](t, router, user, http.MethodPut, "/api/assistant/tasks",
			assistantTask{Name: "Inspect", Prompt: "inspect selected files", ProjectID: projectID, Model: model, IntervalSec: 60}, http.StatusOK)
		if _, err := loadAssistantTask(selected.AssistantRepo, user.ID, created.ID); err != nil {
			t.Fatalf("selected schedule definition missing: %v", err)
		}
		if _, err := loadAssistantTask(primary.AssistantRepo, user.ID, created.ID); err == nil {
			t.Fatal("scheduled task was written into the legacy store")
		}
	})
	t.Run("resume pinned job and settle selected reply", func(t *testing.T) {
		job := domain.ScheduleJob{ID: jobID, ProjectID: projectID, Name: "Inspect", AssistantPrompt: "inspect selected files",
			AssistantModel: model, RunAsUserID: user.ID, SkipDispatch: true, SessionMode: domain.ScheduleSessionFixed, FixedSessionID: sessionID}
		result, err := h.runScheduleJobPromptResult(job, nil)
		if err != nil || result.SessionID != sessionID || !strings.Contains(result.Message, "selected result") ||
			!strings.Contains(result.Message, "```notification") {
			t.Fatalf("scheduled result = %+v, err = %v", result, err)
		}
		got, ok := selected.AssistantSession(user.ID, sessionID)
		if !ok || len(got.Messages) != 4 || !strings.Contains(got.Messages[3].Content, "selected result") ||
			strings.Contains(got.Messages[3].Content, "```notification") {
			t.Fatalf("selected transcript did not retain the cleaned reply: %+v", got.Messages)
		}
		legacy, ok := primary.AssistantSession(user.ID, sessionID)
		if !ok || len(legacy.Messages) != 2 || legacy.Messages[1].Content != "legacy transcript" {
			t.Fatal("running the selected conversation modified the legacy transcript")
		}
	})
}

func TestScheduledRetentionUsesSelectedHistory(t *testing.T) {
	primary, selected := cvAStore(t), cvAStore(t)
	const userID = 801
	const taskID = "retention-scheduled-task"
	for _, seed := range []struct {
		store   *repo.Store
		session string
		task    string
	}{
		{primary, "same-id", taskID},
		{selected, "same-id", "unrelated-task"},
		{primary, "legacy-only", taskID},
		{selected, "selected-expired", taskID},
		{selected, "selected-retained", taskID},
	} {
		if err := seed.store.PutAssistantSession(userID, domain.AssistantSession{ID: seed.session,
			Source: domain.AssistantSourceScheduled, TaskID: seed.task, Title: seed.session}); err != nil {
			t.Fatal(err)
		}
	}
	h := &assistantHandlers{deps: &deps{repo: primary, historyStore: selected.AssistantRepo}}
	h.deleteScheduledSessions(taskID, "selected-retained", userID, time.Now().Add(time.Minute))
	if _, ok := selected.AssistantSession(userID, "selected-expired"); ok {
		t.Error("the selected history kept the superseded scheduled conversation")
	}
	for _, id := range []string{"same-id", "selected-retained"} {
		if _, ok := selected.AssistantSession(userID, id); !ok {
			t.Errorf("retention removed selected conversation %s outside the cleanup", id)
		}
	}
	for _, id := range []string{"same-id", "legacy-only"} {
		if _, ok := primary.AssistantSession(userID, id); !ok {
			t.Errorf("retention changed legacy conversation %s", id)
		}
	}
}

func TestScheduledResultRejectsAReplyFromAnotherGeneration(t *testing.T) {
	store := cvAStore(t)
	const userID = 805
	generation := domain.AssistantGeneration{ID: "original-generation", SessionID: "scheduled-result", ProjectID: "project"}
	session := domain.AssistantSession{ID: generation.SessionID, ProjectID: generation.ProjectID, Title: "Schedule result",
		Messages: []domain.AssistantMessage{{Role: "user", Content: "scheduled prompt"}, {
			Role: "assistant", GenerationID: "intervening-turn", Content: `{"message":"different turn"}`,
		}},
	}
	if err := store.PutAssistantSession(userID, session); err != nil {
		t.Fatal(err)
	}
	h := &assistantHandlers{deps: &deps{repo: store}}
	task := assistantTask{}
	if err := h.readScheduledTurn(domain.User{ID: userID}, &task, generation, 1, "", ""); err == nil ||
		task.LastStatus != "error" || task.LastMessage != "" {
		t.Fatalf("the scheduled task accepted a different turn's reply: status %q, message %q, error %v",
			task.LastStatus, task.LastMessage, err)
	}
}
