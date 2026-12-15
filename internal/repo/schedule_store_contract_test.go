// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/schedulestore"
	"gorm.io/gorm"
)

func TestProjectScheduleSQLContract(t *testing.T) {
	t.Run("SQLite", func(t *testing.T) {
		testProjectScheduleSQLContract(t, openSQLiteContractFixture(t))
	})
	t.Run("MySQL", func(t *testing.T) {
		testProjectScheduleSQLContract(t, openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_MYSQL_PROJECT_SCHEDULE_DSN"))
	})
	t.Run("PostgreSQL", func(t *testing.T) {
		testProjectScheduleSQLContract(t, openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_POSTGRES_PROJECT_SCHEDULE_DSN"))
	})
}

func testProjectScheduleSQLContract(t *testing.T, open func() (*Store, error)) {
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
	var jobs, other schedulestore.Store = first.CatalogRepo, peer.CatalogRepo

	bot, _ := notificationFixture(t, first, "project-schedule-contract")
	now := time.Now().UTC().Truncate(time.Second)
	started := now.Add(-5 * time.Minute)
	job := domain.ScheduleJob{
		ID: "older-project-schedule", ProjectID: bot.ProjectID, Name: "Legacy project check", Enabled: true,
		Cron: "0 * * * *", SkipDispatch: true, AssistantPrompt: "Check delivery", OwnerUserID: 741,
		RunAsUserID: 742, SessionMode: domain.ScheduleSessionFixed, CreatedAt: now.Add(-48 * time.Hour),
		Notifications: []domain.NotificationBinding{{BotID: bot.ID, Events: []string{"succeeded", "failed"}, Template: "legacy {{ai.summary}}"}},
	}
	if err := first.DB.Create(&scheduleJobRow{ID: job.ID, Name: job.Name, Enabled: 1, Payload: mustJSON(job)}).Error; err != nil {
		t.Fatal(err)
	}
	if posted, ok := other.ScheduleJob(job.ID); !ok || posted.ProjectID != job.ProjectID ||
		posted.OwnerUserID != job.OwnerUserID || posted.RunAsUserID != job.RunAsUserID ||
		posted.Cron != job.Cron || !posted.CreatedAt.Equal(job.CreatedAt) {
		t.Fatalf("legacy schedule lost its identity or recurrence: %+v", posted)
	}

	// A history write that fails must leave a job eligible for another claim.
	writeError := errors.New("schedule history write unavailable")
	const callback = "test:fail_schedule_history_insert"
	creates := first.DB.Callback().Create()
	if err := creates.Before("gorm:create").Register(callback, func(tx *gorm.DB) {
		if tx.Statement.Table == "schedule_job_executions" {
			_ = tx.AddError(writeError)
		}
	}); err != nil {
		t.Fatal(err)
	}
	_, claimErr := jobs.ClaimScheduleJob(job.ID, "timer", started, nil)
	if err := creates.Remove(callback); err != nil {
		t.Fatal(err)
	}
	if saved, _ := other.ScheduleJob(job.ID); !errors.Is(claimErr, writeError) ||
		!saved.LastRunAt.IsZero() || saved.LastTraceID != "" || other.CountScheduleJobExecutions([]string{job.ID}) != 0 {
		t.Fatalf("failed claim left a running job or history: %+v, error %v", saved, claimErr)
	}

	type claim struct {
		job domain.ScheduleJob
		err error
	}
	start := make(chan struct{})
	results := make(chan claim, 2)
	for index, store := range []schedulestore.Store{jobs, other} {
		origin := []string{"timer", "manual_run"}[index]
		go func() {
			<-start
			value, err := store.ClaimScheduleJob(job.ID, origin, started, nil)
			results <- claim{value, err}
		}()
	}
	close(start)
	var winning domain.ScheduleJob
	alreadyRunning := 0
	for range 2 {
		result := <-results
		switch {
		case errors.Is(result.err, schedulestore.ErrAlreadyRunning):
			alreadyRunning++
		case result.err != nil:
			t.Fatal(result.err)
		case winning.ID != "":
			t.Fatal("both stores started the same schedule")
		default:
			winning = result.job
		}
	}
	history := other.ScheduleJobExecutions(schedulestore.ExecutionQuery{JobIDs: []string{job.ID}})
	if alreadyRunning != 1 || winning.LastTraceID == "" || winning.LastStatus != "running" ||
		!winning.LastRunAt.Equal(started) || len(history) != 1 || history[0].ID != domain.ScheduleJobExecutionID(winning.LastTraceID) ||
		history[0].ProjectID != job.ProjectID || history[0].TriggerOrigin == "" {
		t.Fatalf("winning claim did not persist one occurrence: %+v, history %+v", winning, history)
	}
	running := history[0]
	if err := other.RecordScheduleJobSession(winning, running.ID, "live-schedule-chat"); err != nil {
		t.Fatal(err)
	}
	proposed := job
	proposed.Name, proposed.Enabled = "Revised schedule", false
	proposed.Notifications = domain.CloneNotificationBindings(job.Notifications)
	proposed.Notifications[0].Template = "next {{ai.summary}}"
	edited, err := jobs.SaveScheduleJobDefinition(proposed, job)
	if err != nil || edited.Enabled || edited.Name != proposed.Name || edited.LastTraceID != winning.LastTraceID ||
		edited.FixedSessionID != "live-schedule-chat" || edited.LastSessionID != "live-schedule-chat" ||
		len(edited.NotificationSnapshot) != 1 || edited.NotificationSnapshot[0].Template != "legacy {{ai.summary}}" {
		t.Fatalf("definition edit replaced the running occurrence: %+v, %v", edited, err)
	}
	wrongProject := edited
	wrongProject.ProjectID = "another-project"
	if _, err := other.SetScheduleJobEnabledFor(wrongProject, true); !errors.Is(err, schedulestore.ErrJobChanged) {
		t.Fatalf("a stale project's toggle was accepted: %v", err)
	}
	if err := other.DeleteScheduleJobFor(wrongProject); !errors.Is(err, schedulestore.ErrJobChanged) {
		t.Fatalf("a stale project's delete was accepted: %v", err)
	}

	finish := started.Add(2 * time.Minute)
	winning.LastStatus, winning.LastAssistantMessage, winning.LastSessionID = "success", "delivery done", "live-schedule-chat"
	running.Status, running.AssistantMessage, running.SessionID, running.FinishedAt = "success", winning.LastAssistantMessage, winning.LastSessionID, &finish
	running.DurationMs = finish.Sub(started).Milliseconds()
	for _, store := range []schedulestore.Store{jobs, other} {
		if err := store.FinishScheduleJob(winning, running); err != nil {
			t.Fatal(err)
		}
	}
	entries, total := other.ScheduleJobExecutionPage(schedulestore.ExecutionPageQuery{
		JobIDs: []string{job.ID}, Status: "success", Since: started.Add(-time.Second), Search: "DELIVERY DONE",
	})
	overview, _ := other.ScheduleJobExecutionOverview([]string{job.ID}, now)
	deliveries, err := peer.NotificationDeliveries(job.ProjectID)
	if total != 1 || len(entries) != 1 || entries[0].SessionID != "live-schedule-chat" ||
		overview.Finished != 1 || overview.Success != 1 || err != nil || len(deliveries) != 1 ||
		deliveries[0].Content != "legacy delivery done" {
		t.Fatalf("finished receipt was not atomic and idempotent: %+v, %+v, %+v, %v", entries, overview, deliveries, err)
	}
	if hidden := jobs.ScheduleJobExecutions(schedulestore.ExecutionQuery{JobIDs: []string{}}); len(hidden) != 0 {
		t.Fatalf("empty authorized job set returned executions: %+v", hidden)
	}
	replacement, err := other.ClaimScheduleJob(job.ID, "manual_run", started, func(current domain.ScheduleJob, completion time.Time) error {
		if current.Name != proposed.Name || current.Enabled || !completion.Equal(finish) {
			t.Fatalf("peer claim lost configuration or the persisted cron completion: %+v, %s", current, completion)
		}
		return nil
	})
	if err != nil || replacement.LastTraceID == winning.LastTraceID {
		t.Fatalf("manual replacement of disabled job: %+v (%v)", replacement, err)
	}
	if err := jobs.RecordScheduleJobSession(winning, running.ID, "late-session"); err != nil {
		t.Fatal(err)
	}
	if err := jobs.FinishScheduleJob(winning, running); err != nil {
		t.Fatal(err)
	}
	if current, _ := other.ScheduleJob(job.ID); current.LastStatus != "running" || current.LastTraceID != replacement.LastTraceID || current.LastSessionID != "" {
		t.Fatalf("old trace changed an occurrence with the same start: %+v", current)
	}
	if err := jobs.RecoverScheduleJobs(now, "service restarted"); err != nil {
		t.Fatal(err)
	}
	if current, _ := other.ScheduleJob(job.ID); current.LastStatus != "failed" || current.LastError != "service restarted" {
		t.Fatalf("stale running job was not recovered: %+v", current)
	}
	if latest := other.ScheduleJobExecutions(schedulestore.ExecutionQuery{TraceID: replacement.LastTraceID}); len(latest) != 1 || latest[0].Status != "failed" {
		t.Fatalf("history did not follow recovery: %+v", latest)
	}
	shared, err := other.PublishSharedSchedule(job.ID, job.ProjectID, domain.SharedScheduleVersion{Name: "Share this check", Prompt: "Check delivery"}, 0)
	if err != nil || shared.SourceJobID != job.ID || shared.SourceProjectID != job.ProjectID || shared.Version != 1 {
		t.Fatalf("shared version lost its source schedule: %+v, %v", shared, err)
	}
	if _, err := jobs.PublishSharedSchedule(job.ID, job.ProjectID, shared, 0); !errors.Is(err, schedulestore.ErrSharedVersionConflict) {
		t.Fatalf("shared version overwrote its predecessor: %v", err)
	}
	if err := other.DeleteScheduleJobFor(replacement); err != nil {
		t.Fatal(err)
	}
	if persisted, err := jobs.SharedScheduleVersion(shared.ID, 1); err != nil || persisted.Prompt != shared.Prompt {
		t.Fatalf("pinned shared version did not survive source deletion: %+v, %v", persisted, err)
	}
	if err := jobs.FinishScheduleJob(winning, running); err != nil {
		t.Fatal(err)
	}
	if count := other.CountScheduleJobExecutions([]string{job.ID}); count != 0 {
		t.Fatalf("execution history outlived deletion: %d", count)
	}

	start = make(chan struct{})
	writes := make(chan error, 2)
	for index, store := range []schedulestore.Store{jobs, other} {
		triggerID := []string{"project-trigger-first", "project-trigger-second"}[index]
		go func() {
			<-start
			trigger := domain.ScheduleJob{ID: triggerID, ProjectID: job.ProjectID, Name: "Project trigger", WorkflowID: "legacy-flow", IntervalSec: 60}
			_, err := store.SaveScheduleJobDefinition(trigger, domain.ScheduleJob{})
			writes <- err
		}()
	}
	close(start)
	saved, conflicts := 0, 0
	for range 2 {
		err := <-writes
		switch {
		case err == nil:
			saved++
		case errors.Is(err, schedulestore.ErrTriggerConfigExists):
			conflicts++
		default:
			t.Fatal(err)
		}
	}
	if saved != 1 || conflicts != 1 {
		t.Fatalf("project trigger creation was not serialized: saved=%d conflict=%d", saved, conflicts)
	}
}
