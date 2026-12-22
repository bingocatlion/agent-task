// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"testing"

	"mantis.local/mantis/hub/storage/sqlite"
)

func TestTaskHierarchyKeepsLegacyFingerprintAndRejectsUnsupportedAdapter(t *testing.T) {
	owner := Actor{ID: "owner", Owner: true}
	in := CreateTasksInput{Project: "demo", RequestID: "old-request",
		Tasks: []BatchTaskDraft{{Ref: "task", TaskDraft: TaskDraft{Title: "An original task"}}}}
	payload, err := taskBatchPayload(owner, in)
	if err != nil || string(payload) != `{"project":"demo","request_id":"old-request","tasks":[{"ref":"task","title":"An original task"}]}` {
		t.Fatalf("legacy request bytes changed: %s, %v", payload, err)
	}
	runtime := &PostgresRuntime{}
	_, err = runtime.createTask(t.Context(), owner, CreateTaskInput{Project: "demo", RequestID: "new-request",
		TaskDraft: TaskDraft{Title: "Child", ParentTaskID: "existing-parent"}})
	if err == nil || PublicFault(err).Code != "STORAGE_UNAVAILABLE" {
		t.Fatalf("unbound adapter dropped explicit hierarchy: %v", err)
	}
}

func TestTaskHierarchyRollupStatuses(t *testing.T) {
	for _, trial := range []struct {
		status string
		row    sqlite.TaskHierarchy
	}{
		{"doing", sqlite.TaskHierarchy{Doing: 1, Blocked: 1}},
		{"blocked", sqlite.TaskHierarchy{Blocked: 1, Todo: 1}},
		{"todo", sqlite.TaskHierarchy{Todo: 1, Review: 1}},
		{"review", sqlite.TaskHierarchy{Review: 1, Done: 1}},
		{"done", sqlite.TaskHierarchy{Done: 2}},
	} {
		t.Run(trial.status, func(t *testing.T) {
			task := Task{Status: "todo"}
			applyTaskHierarchy(&task, trial.row)
			if task.Status != "todo" || task.ChildSummary == nil ||
				task.ChildSummary.Status != trial.status || task.ChildSummary.Total != 2 {
				t.Fatalf("parent lifecycle or rollup mismatch: %+v", task)
			}
		})
	}
}
