// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"strings"
	"testing"

	"agentflow/internal/domain"
)

func TestTerminalRunAndTaskCommitTogether(t *testing.T) {
	for _, readOnly := range []bool{false, true} {
		name := "ordinary role rolls back a failed task write"
		if readOnly {
			name = "dedicated worker leaves task projection to API"
		}
		t.Run(name, func(t *testing.T) {
			store, err := OpenTest()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(store.Close)
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			const taskID = "terminal-commit-task"
			run := domain.Run{
				ID: "terminal-commit-run", Status: "running",
				ExecutionContext: domain.TelemetryContext{TaskID: taskID},
			}
			must(store.PutRun(run))
			must(store.PutTask(domain.Task{ID: taskID, RunID: run.ID, Status: "running"}))
			must(store.DB.Exec(`CREATE TRIGGER reject_terminal_task BEFORE UPDATE ON tasks
				WHEN NEW.id = 'terminal-commit-task' AND NEW.status = 'completed'
				BEGIN SELECT RAISE(ABORT, 'terminal_task_write_denied'); END`).Error)
			store.RunsRepo.nativeFamilyWorker = readOnly
			run.Status = "succeeded"
			err = store.PutRun(run)
			task, _ := store.Task(taskID)
			if readOnly {
				must(err)
				if got, _ := store.RunState(run.ID); got.Status != "succeeded" || task.Status != "running" {
					t.Fatalf("restricted writes changed task or failed to commit Run: run=%s task=%s", got.Status, task.Status)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "terminal_task_write_denied") {
				t.Fatalf("terminal commit error=%v", err)
			}
			if got, _ := store.RunState(run.ID); got.Status != "running" || task.Status != "running" {
				t.Fatalf("partial terminal commit: run=%s task=%s", got.Status, task.Status)
			}
			must(store.DB.Exec("DROP TRIGGER reject_terminal_task").Error)
			must(store.PutRun(run))
			task, _ = store.Task(taskID)
			if got, _ := store.RunState(run.ID); got.Status != "succeeded" || task.Status != "completed" {
				t.Fatalf("retry did not commit both terminal states: run=%s task=%s", got.Status, task.Status)
			}
		})
	}
}
