// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/assistantstore"
	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestAssistantTaskRoutesAndTickerUseSelectedStorage(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "selected-assistant-task-test-secret")
	fixture, owner := workbenchFixture(t)
	application := fixture.repo
	if err := application.PutUser(domain.User{LoginName: "assistant-task-outsider", CodeBuddyAPIKey: "test-only"}); err != nil {
		t.Fatal(err)
	}
	outsider, _ := application.UserByLoginName("assistant-task-outsider")
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)

	const id, dueID, project = "selected-manual-task", "selected-due-task", "workbench"
	if err := application.PutAssistantTask(owner.ID, domain.AssistantTask{ID: id, ProjectID: project, Name: "General repository task"}); err != nil {
		t.Fatal(err)
	}
	if err := selected.PutAssistantTask(owner.ID, domain.AssistantTask{
		ID: dueID, ProjectID: project, Name: "Due task", Prompt: "Check the calendar",
		Enabled: true, IntervalSec: 60, LastRunAt: time.Now().UTC().Add(-2 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	resume := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(func() {
		resume()
		waitForAssistantTaskWork(t)
	})
	assemble := func(run func(context.Context, string, domain.User) (string, error)) (http.Handler, *assistantHandlers) {
		t.Helper()
		en := engine.New(application, runtime.NewManager(t.TempDir()))
		var handler *assistantHandlers
		router := newWithNotifications(application, en, tracker.NewService(), "", "", notification.New(application), nil,
			func(h *assistantHandlers, _ *runsHandlers) {
				if h.scheduledTaskStorage() != application.AssistantRepo {
					t.Fatal("normal server assembly did not choose the SQL scheduler adapter")
				}
				h.scheduledTasks = selected.AssistantRepo
				h.generate, h.titleSummary = run, fixture.titleSummary
				handler = h
			})
		return router, handler
	}
	api, _ := assemble(func(ctx context.Context, _ string, _ domain.User) (string, error) {
		close(started)
		select {
		case <-release:
			return "手动执行完成", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	})
	var tickCalls atomic.Int32
	peer, worker := assemble(func(context.Context, string, domain.User) (string, error) {
		tickCalls.Add(1)
		return "自动执行完成", nil
	})

	const base = "/api/assistant/tasks"
	call := func(router http.Handler, user domain.User, method, path, body string, status int, result any) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", "http://"+req.Host)
		token, err := auth.NewClientFromEnv().SignUser(domainUserToAuth(user))
		if err != nil {
			t.Fatal(err)
		}
		req.AddCookie(&http.Cookie{Name: authCookieName, Value: token})
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, rec.Code, status, rec.Body)
		}
		if result != nil {
			if err := json.Unmarshal(rec.Body.Bytes(), result); err != nil {
				t.Fatal(err)
			}
		}
	}
	var definition domain.AssistantTask
	call(api, owner, http.MethodPut, base, `{"id":"selected-manual-task","projectId":"workbench","name":"Selected task","prompt":"Check the app","intervalSec":60,"lastStatus":"ok","sessionId":"forged"}`, http.StatusOK, &definition)
	if definition.ID != id || definition.UserID != owner.ID || definition.ProjectID != project || definition.LastStatus != "idle" ||
		definition.SessionID != "" || definition.CreatedAt.IsZero() || definition.LastRunAt.IsZero() {
		t.Fatalf("save did not return the selected owner's stamped definition: %+v", definition)
	}
	var list []domain.AssistantTask
	call(api, owner, http.MethodGet, base+"?projectId="+project, "", http.StatusOK, &list)
	if len(list) != 2 {
		t.Fatalf("owner did not see both tasks in the selected store: %+v", list)
	}
	call(api, outsider, http.MethodGet, base, "", http.StatusOK, &list)
	if len(list) != 0 {
		t.Fatalf("another owner saw private schedules: %+v", list)
	}
	call(api, outsider, http.MethodPut, base, `{"id":"other","projectId":"workbench","name":"Forbidden","prompt":"p","intervalSec":60}`, http.StatusForbidden, nil)

	call(api, owner, http.MethodPost, base+"/"+id+"/run", "", http.StatusAccepted, nil)
	awaitAssistantTaskSignal(t, started)
	claimed, _ := selected.AssistantTask(owner.ID, id)
	if claimed.LastStatus != "running" || !claimed.LastRunAt.After(definition.LastRunAt) {
		t.Fatalf("the accepted request did not durably claim the selected task: %+v", claimed)
	}
	call(peer, owner, http.MethodPost, base+"/"+id+"/run", "", http.StatusTooManyRequests, nil)
	worker.tickAssistantTasks()
	due, _ := selected.AssistantTask(owner.ID, dueID)
	if tickCalls.Load() != 1 || due.LastStatus != "ok" || due.LastMessage != "自动执行完成" || due.SessionID == "" {
		t.Fatalf("tick did not claim and publish through the selected store: calls=%d task=%+v", tickCalls.Load(), due)
	}
	resume()
	waitForAssistantTaskWork(t)
	finished, _ := selected.AssistantTask(owner.ID, id)
	if finished.LastStatus != "ok" || finished.LastMessage != "手动执行完成" || finished.SessionID == "" {
		t.Fatalf("manual receipt was absent from the selected store: %+v", finished)
	}
	call(api, owner, http.MethodDelete, base+"/"+id, "", http.StatusOK, nil)
	if _, found := selected.AssistantTask(owner.ID, id); found {
		t.Fatal("delete left the selected task behind")
	}
	if original, found := application.AssistantTask(owner.ID, id); !found || original.Name != "General repository task" {
		t.Fatalf("a route bypassed the selected store: %+v", original)
	}
}

func TestAssistantStaleTaskResultKeepsReplacementConversation(t *testing.T) {
	first, owner := workbenchFixture(t)
	peer := &assistantHandlers{deps: first.deps, titleSummary: first.titleSummary}
	const id = "stale-conversation-task"
	task, err := first.scheduledTaskStorage().SaveAssistantTaskDefinition(owner.ID, domain.AssistantTask{
		ID: id, ProjectID: "workbench", Name: "Cleanup test", Prompt: "Check the app", IntervalSec: 60,
	})
	if err != nil {
		t.Fatal(err)
	}
	previousRun := time.Now().UTC().Add(-time.Hour)
	// Read a first claim at a controlled time, then hold its real generation
	// in flight while a separate handler takes over the expired SQL lease.
	task.LastRunAt, task.LastStatus = previousRun.Add(-time.Minute), "idle"
	if err := first.repo.PutAssistantTask(owner.ID, task); err != nil {
		t.Fatal(err)
	}
	original, accepted, err := first.claimAssistantTask(owner.ID, id, previousRun, assistantstore.TaskManual)
	if err != nil || !accepted {
		t.Fatalf("original claim accepted=%v err=%v", accepted, err)
	}
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	resume := func() { releaseOnce.Do(func() { close(release) }) }
	first.generate = func(ctx context.Context, _ string, _ domain.User) (string, error) {
		close(started)
		select {
		case <-release:
			return "旧执行完成", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	replacementStarted, replacementRelease, replacementDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var replacementReleaseOnce sync.Once
	resumeReplacement := func() { replacementReleaseOnce.Do(func() { close(replacementRelease) }) }
	peer.generate = func(ctx context.Context, _ string, _ domain.User) (string, error) {
		close(replacementStarted)
		select {
		case <-replacementRelease:
			return "替换执行完成", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	go func() {
		defer close(done)
		first.runClaimedAssistantTask(owner, original)
	}()
	t.Cleanup(func() {
		resume()
		awaitAssistantTaskSignal(t, done)
	})
	awaitAssistantTaskSignal(t, started)
	replacement, accepted, err := peer.claimAssistantTask(owner.ID, id, time.Now().UTC(), assistantstore.TaskManual)
	if err != nil || !accepted {
		t.Fatalf("replacement claim accepted=%v err=%v", accepted, err)
	}
	go func() {
		defer close(replacementDone)
		peer.runClaimedAssistantTask(owner, replacement)
	}()
	t.Cleanup(func() {
		resumeReplacement()
		awaitAssistantTaskSignal(t, replacementDone)
	})
	awaitAssistantTaskSignal(t, replacementStarted)

	resume()
	awaitAssistantTaskSignal(t, done)
	persisted, _ := first.scheduledTaskStorage().AssistantTask(owner.ID, id)
	history := first.repo.ListAssistantSessionsByTask(domain.AssistantSourceScheduled, id)
	if persisted.LastStatus != "running" || !persisted.LastRunAt.Equal(replacement.LastRunAt) || len(history) != 1 {
		t.Fatalf("stale result replaced the claim or removed the newer conversation: %+v history=%+v", persisted, history)
	}
	remainingSessionID := history[0].ID
	resumeReplacement()
	awaitAssistantTaskSignal(t, replacementDone)
	published, _ := peer.scheduledTaskStorage().AssistantTask(owner.ID, id)
	if published.LastStatus != "ok" || published.LastMessage != "替换执行完成" || published.SessionID != remainingSessionID {
		t.Fatalf("replacement could not publish into its original session: %+v", published)
	}
}

func awaitAssistantTaskSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatal("assistant task did not reach the expected step")
	}
}

func waitForAssistantTaskWork(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := inflightTasks.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}
