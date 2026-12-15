// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"

	"gorm.io/gorm"
)

func TestSQLRunnerTaskCleanupPayloadRoundTrip(t *testing.T) {
	store, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	const key = "legacy-runner-task"
	if err := store.DB.Exec(`INSERT INTO runner_tasks (id,provider,status,payload) VALUES (?,?,?,?)`, key, "terminal", domain.RunnerTaskSuccess,
		`{"prompt":"original","action":"cleanup_run","workspace":"runs/existing","startedAt":"2025-02-04 05:06:07.987654"}`).Error; err != nil {
		t.Fatal(err)
	}
	legacy, ok := store.RunnerTask(key)
	if !ok || legacy.Prompt != "original" || legacy.ExpectedWorkspaceIdentity != "" || legacy.WorkspaceCleanupGeneration != 0 ||
		legacy.StartedAt == nil || legacy.StartedAt.Nanosecond() != 987654000 {
		t.Fatalf("legacy SQL task was not decoded with its existing defaults: %+v", legacy)
	}
	want := domain.RunnerTask{ID: "restored-cleanup-task", RunnerID: "test-machine", RunID: "test-run", Provider: "terminal", Status: domain.RunnerTaskSuccess,
		Action: domain.RunnerTaskActionCleanupRun, Workspace: "runs/test-run", ExpectedWorkspaceIdentity: strings.Repeat("b", 64),
		WorkspaceCleanupGeneration: 5, Outputs: &domain.RunnerTaskOutputs{WorkspaceIdentity: strings.Repeat("b", 64), WorkspaceCleanupWitness: strings.Repeat("c", 64)}}
	if err := store.PutRunnerTask(want); err != nil {
		t.Fatal(err)
	}
	got, ok := store.RunnerTask(want.ID)
	if !ok || got.Status != want.Status || got.RunID != want.RunID || got.Action != want.Action || got.Workspace != want.Workspace ||
		got.ExpectedWorkspaceIdentity != want.ExpectedWorkspaceIdentity || got.WorkspaceCleanupGeneration != want.WorkspaceCleanupGeneration ||
		got.Outputs == nil || got.Outputs.WorkspaceCleanupWitness != want.Outputs.WorkspaceCleanupWitness {
		t.Fatalf("stored SQL cleanup task lost its workspace binding or witness: %+v", got)
	}
}

func TestSQLRunnerEventsPreferExactRestoredTime(t *testing.T) {
	store, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	// QueryFields normally names model columns explicitly. The real event
	// reader must continue to work even with that option on legacy schemas.
	reader := *store.RunnersRepo
	reader.deps = &deps{DB: store.DB.Session(&gorm.Session{QueryFields: true})}
	if store.DB.Migrator().HasColumn(&runnerTaskEventRow{}, "ts_exact_utc") {
		t.Fatal("ordinary model migration installed the opt-in forensic column")
	}
	const task = "terminal-log-history"
	legacyAt := time.Date(2026, 12, 15, 1, 2, 3, 123456000, time.UTC)
	events := []domain.RunnerTaskEvent{{Seq: 3, Type: "stdout", Data: "legacy", Ts: legacyAt}}
	if n, err := store.AppendRunnerTaskEvents(task, events); err != nil || n != 1 {
		t.Fatalf("legacy event insertion failed: %d %v", n, err)
	}
	if got := reader.RunnerTaskEvents(task); !slices.EqualFunc(got, events, sameRunnerEvent) {
		t.Fatalf("legacy database changed event history: %+v", got)
	}
	if err := store.DB.Exec(`ALTER TABLE runner_task_events ADD COLUMN ts_exact_utc TEXT NULL`).Error; err != nil {
		t.Fatal(err)
	}
	newAt := time.Date(2026, 12, 15, 1, 2, 4, 456789123, time.UTC)
	if err := store.DB.Exec(`INSERT INTO runner_task_events (task_id,seq,type,data,ts,ts_exact_utc) VALUES (?,?,?,?,?,?)`,
		task, 9, "stderr", "restored", newAt.Truncate(time.Microsecond), newAt.Format(time.RFC3339Nano)).Error; err != nil {
		t.Fatal(err)
	}
	// Ordinary inserts still write the legacy column, even on a schema
	// carrying the optional read field.
	ordinary := domain.RunnerTaskEvent{Seq: 17, Type: "system", Data: "ordinary", Ts: legacyAt}
	if n, err := store.AppendRunnerTaskEvents(task, []domain.RunnerTaskEvent{ordinary}); err != nil || n != 1 {
		t.Fatalf("ordinary insert on enhanced schema failed: %d %v", n, err)
	}
	want := []domain.RunnerTaskEvent{{Seq: 9, Type: "stderr", Data: "restored", Ts: newAt}, ordinary}
	if got := reader.RunnerTaskEventsAfter(task, 3); !slices.EqualFunc(got, want, sameRunnerEvent) {
		t.Fatalf("enhanced SQL read changed event sequence or exact nanoseconds: %+v", got)
	}
	for _, invalid := range []string{"", "malformed", "123456789", "2026-12-15T01:02:04.456789123+00:00", "2026-12-15T01:02:04.456788123Z"} {
		if err := store.DB.Exec(`UPDATE runner_task_events SET ts_exact_utc=? WHERE task_id=? AND seq=9`, invalid, task).Error; err != nil {
			t.Fatal(err)
		}
		if got := reader.RunnerTaskEventsAfter(task, 3); len(got) != 0 {
			t.Fatalf("corrupt restored timestamp %q was silently replaced or skipped: %+v", invalid, got)
		}
	}
}

func sameRunnerEvent(got, want domain.RunnerTaskEvent) bool {
	return got.Seq == want.Seq && got.Type == want.Type && got.Data == want.Data && got.Ts.Equal(want.Ts)
}
