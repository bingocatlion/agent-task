// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"testing"
	"time"

	"agentflow/internal/assistantstore"
	"agentflow/internal/domain"
)

func TestAssistantScheduledTaskSQLContract(t *testing.T) {
	t.Run("SQLite", func(t *testing.T) {
		testAssistantScheduledTasks(t, openSQLiteContractFixture(t))
	})
	t.Run("MySQL", func(t *testing.T) {
		testAssistantScheduledTasks(t, openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_MYSQL_ASSISTANT_TASK_DSN"))
	})
	t.Run("PostgreSQL", func(t *testing.T) {
		testAssistantScheduledTasks(t, openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_POSTGRES_ASSISTANT_TASK_DSN"))
	})
}

func testAssistantScheduledTasks(t *testing.T, open func() (*Store, error)) {
	t.Helper()
	first, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.Close)
	peer, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	var tasks, other assistantstore.ScheduledTasks = first.AssistantRepo, peer.AssistantRepo
	bot, _ := notificationFixture(t, first, "scheduled-task-contract")
	const owner, outsider = int64(751), int64(752)
	const id = "scheduled-task-contract-legacy"
	bindings := []domain.NotificationBinding{
		{BotID: bot.ID, Events: []string{"succeeded", "failed"}, Template: "legacy {{ai.summary}}"},
	}
	now := time.Now().UTC().Truncate(time.Second)
	legacyStart := now.Add(-5 * time.Minute)
	legacyCreated := now.Add(-time.Hour)
	legacy := assistantTaskRow{
		ID: id, UserID: owner, ProjectID: bot.ProjectID, Name: "Legacy scheduled prompt", Enabled: 1, IntervalSec: 60,
		LastRunAt: &legacyStart, Created: &legacyCreated, Updated: &legacyStart,
		Payload: mustJSON(map[string]any{"prompt": "Check the delivery", "lastStatus": "running", "notifications": bindings}),
	}
	if err := first.DB.Create(&legacy).Error; err != nil {
		t.Fatal(err)
	}
	saved, found := other.AssistantTask(owner, id)
	if !found || saved.UserID != owner || saved.ProjectID != bot.ProjectID || saved.Name != legacy.Name ||
		!saved.CreatedAt.Equal(legacyCreated) || !saved.UpdatedAt.Equal(legacyStart) || !saved.LastRunAt.Equal(legacyStart) ||
		saved.IntervalSec != 60 || saved.Prompt != "Check the delivery" {
		t.Fatalf("legacy row lost metadata: %+v", saved)
	}
	if _, found := other.AssistantTask(outsider, id); found || len(other.ListAssistantTasks(outsider)) != 0 {
		t.Fatal("another owner read the task")
	}
	if _, err := other.SaveAssistantTaskDefinition(outsider, saved); err == nil {
		t.Fatal("another owner saved the task")
	}
	if _, accepted, err := other.ClaimAssistantTask(outsider, id, now, assistantstore.TaskManual); err != nil || accepted {
		t.Fatalf("another owner claimed the task: accepted=%v err=%v", accepted, err)
	}
	if err := other.DeleteAssistantTask(outsider, id); err == nil {
		t.Fatal("another owner deleted the task")
	}
	if due, err := tasks.DueAssistantTasks(legacyStart.Add(4*time.Minute - time.Second)); err != nil || len(due) != 0 {
		t.Fatalf("legacy running task became due before four minutes: %+v (%v)", due, err)
	}
	if due, err := other.DueAssistantTasks(legacyStart.Add(4 * time.Minute)); err != nil || len(due) != 1 || due[0].ID != id {
		t.Fatalf("legacy running task was not reclaimable after four minutes: %+v (%v)", due, err)
	}

	type response struct {
		task     domain.AssistantTask
		accepted bool
		err      error
	}
	start := make(chan struct{})
	results := make(chan response, 2)
	for index, store := range []assistantstore.ScheduledTasks{tasks, other} {
		triggers := []assistantstore.TaskTrigger{assistantstore.TaskScheduled, assistantstore.TaskManual}
		go func() {
			<-start
			task, accepted, err := store.ClaimAssistantTask(owner, id, now, triggers[index])
			results <- response{task, accepted, err}
		}()
	}
	close(start)
	var original domain.AssistantTask
	for range 2 {
		got := <-results
		if got.err != nil {
			t.Fatal(got.err)
		}
		if got.accepted {
			if original.ID != "" {
				t.Fatal("both API adapters accepted the same occurrence")
			}
			original = got.task
		}
	}
	if original.ID != id || original.LastStatus != "running" || !original.LastRunAt.Equal(now) ||
		len(original.NotificationSnapshot) != 1 || original.NotificationSnapshot[0].Template != "legacy {{ai.summary}}" {
		t.Fatalf("winning claim lost its start or frozen notification: %+v", original)
	}
	if due, err := tasks.DueAssistantTasks(now.Add(5 * time.Minute)); err != nil || len(due) != 0 {
		t.Fatalf("the active generation appeared due under the old stale rule: %+v (%v)", due, err)
	}
	activeAt := now.Add(domain.DefaultScheduleTimeoutMinutes * time.Minute)
	if _, accepted, err := other.ClaimAssistantTask(owner, id, activeAt, assistantstore.TaskManual); err != nil || accepted {
		t.Fatalf("manual run stole a generation within its timeout: accepted=%v err=%v", accepted, err)
	}

	// This edit was composed from the legacy state before the claim. It must
	// retain the current execution state and change only the next attempt.
	saved.Name = "Updated scheduled prompt"
	saved.Notifications[0].Template = "updated {{ai.summary}}"
	saved.LastStatus, saved.LastRunAt, saved.SessionID = "error", time.Time{}, "forged"
	edited, err := other.SaveAssistantTaskDefinition(owner, saved)
	if err != nil || edited.Name != saved.Name || !edited.LastRunAt.Equal(original.LastRunAt) ||
		edited.LastStatus != "running" || edited.SessionID != "" ||
		len(edited.NotificationSnapshot) != 1 || edited.NotificationSnapshot[0].Template != "legacy {{ai.summary}}" {
		t.Fatalf("definition edit overwrote an active claim: %+v (%v)", edited, err)
	}
	if _, accepted, err := other.ClaimAssistantTask(owner, id, activeAt, assistantstore.TaskScheduled); err != nil || accepted {
		t.Fatalf("definition edit released the active execution lease: accepted=%v err=%v", accepted, err)
	}

	replacement, accepted, err := other.ClaimAssistantTask(owner, id, now.Add(35*time.Minute), assistantstore.TaskScheduled)
	if err != nil || !accepted || replacement.ID != original.ID || !replacement.LastRunAt.After(original.LastRunAt) ||
		len(replacement.NotificationSnapshot) != 1 || replacement.NotificationSnapshot[0].Template != "updated {{ai.summary}}" {
		t.Fatalf("takeover did not preserve schedule identity and read the latest definition: %+v accepted=%v (%v)", replacement, accepted, err)
	}
	original.LastStatus, original.LastMessage, original.SessionID = "ok", "old result", "old-session"
	if finished, err := tasks.FinishAssistantTask(owner, original); err != nil || finished {
		t.Fatalf("older generation published its results: finished=%v err=%v", finished, err)
	}
	if current, _ := tasks.AssistantTask(owner, id); current.LastStatus != "running" || !current.LastRunAt.Equal(replacement.LastRunAt) {
		t.Fatalf("stale result changed the replacement: %+v", current)
	}
	if deliveries, err := first.NotificationDeliveries(bot.ProjectID); err != nil || len(deliveries) != 0 {
		t.Fatalf("a stale result enqueued a receipt: %+v (%v)", deliveries, err)
	}

	replacement.LastStatus, replacement.LastMessage = "ok", "current summary"
	replacement.SessionID, replacement.NotificationResult = "current-session", "current receipt"
	if finished, err := other.FinishAssistantTask(owner, replacement); err != nil || !finished {
		t.Fatalf("replacement result was lost: finished=%v err=%v", finished, err)
	}
	replacement.LastStatus, replacement.SessionID = "error", "repeated-session"
	if finished, err := tasks.FinishAssistantTask(owner, replacement); err != nil || finished {
		t.Fatalf("a replay modified the terminal result: finished=%v err=%v", finished, err)
	}
	current, found := tasks.AssistantTask(owner, id)
	if !found || current.LastStatus != "ok" || current.LastMessage != "current summary" ||
		current.SessionID != "current-session" || current.Name != saved.Name || current.ProjectID != bot.ProjectID {
		t.Fatalf("current runtime and definition were not retained: %+v", current)
	}
	deliveries, err := first.NotificationDeliveries(bot.ProjectID)
	if err != nil || len(deliveries) != 1 || deliveries[0].SourceID != id || deliveries[0].Content != "updated current receipt" {
		t.Fatalf("wanted the single winning notification: %+v (%v)", deliveries, err)
	}

	current.Enabled = false
	if _, err := tasks.SaveAssistantTaskDefinition(owner, current); err != nil {
		t.Fatal(err)
	}
	nextAt := now.Add(time.Hour)
	if _, accepted, err := other.ClaimAssistantTask(owner, id, nextAt, assistantstore.TaskScheduled); err != nil || accepted {
		t.Fatalf("scheduler ran a disabled task: accepted=%v err=%v", accepted, err)
	}
	deleted, accepted, err := other.ClaimAssistantTask(owner, id, nextAt, assistantstore.TaskManual)
	if err != nil || !accepted {
		t.Fatalf("run now could not start a disabled task: accepted=%v err=%v", accepted, err)
	}
	if err := tasks.DeleteAssistantTask(owner, id); err != nil {
		t.Fatal(err)
	}
	deleted.LastStatus = "ok"
	if finished, err := other.FinishAssistantTask(owner, deleted); err != nil || finished {
		t.Fatalf("result recreated a deleted task: finished=%v err=%v", finished, err)
	}
	if _, found := tasks.AssistantTask(owner, id); found {
		t.Fatal("task returned after deletion")
	}
}
