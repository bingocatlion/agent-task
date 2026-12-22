// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

// TaskChildSummary describes the current states of a task's direct children.
type TaskChildSummary struct {
	Status  string `json:"status"`
	Total   int    `json:"total"`
	Todo    int    `json:"todo"`
	Doing   int    `json:"doing"`
	Review  int    `json:"review"`
	Done    int    `json:"done"`
	Blocked int    `json:"blocked"`
}

func applyTaskHierarchy(task *Task, hierarchy storage.TaskHierarchy) {
	task.ParentTaskID = hierarchy.Parent
	summary := TaskChildSummary{Todo: hierarchy.Todo, Doing: hierarchy.Doing, Review: hierarchy.Review,
		Done: hierarchy.Done, Blocked: hierarchy.Blocked}
	summary.Total = summary.Todo + summary.Doing + summary.Review + summary.Done + summary.Blocked
	if summary.Total == 0 {
		return
	}
	switch {
	case summary.Doing != 0:
		summary.Status = "doing"
	case summary.Blocked != 0:
		summary.Status = "blocked"
	case summary.Todo != 0:
		summary.Status = "todo"
	case summary.Review != 0:
		summary.Status = "review"
	default:
		summary.Status = "done"
	}
	task.ChildSummary = &summary
}

func requestsTaskHierarchy(in CreateTasksInput) bool {
	for _, draft := range in.Tasks {
		if draft.ParentRef != "" || draft.ParentTaskID != "" {
			return true
		}
	}
	return false
}

func validateTaskParents(in CreateTasksInput, refs map[string]bool) error {
	parents := make(map[string]string)
	for _, draft := range in.Tasks {
		if draft.ParentTaskID != "" && (draft.ParentRef != "" || !validID(draft.ParentTaskID)) {
			return fault("VALIDATION", "Supply either a valid parent_task_id or a batch parent_ref.")
		}
		if draft.ParentRef != "" {
			if !refs[draft.ParentRef] {
				return fault("VALIDATION", "A parent reference is missing from the batch.")
			}
			parents[draft.Ref] = draft.ParentRef
		}
	}
	visiting, checked := make(map[string]bool), make(map[string]bool)
	var acyclic func(string) bool
	acyclic = func(ref string) bool {
		if visiting[ref] {
			return false
		}
		if parents[ref] == "" || checked[ref] {
			return true
		}
		visiting[ref] = true
		if !acyclic(parents[ref]) {
			return false
		}
		delete(visiting, ref)
		checked[ref] = true
		return true
	}
	for ref := range parents {
		if !acyclic(ref) {
			return fault("VALIDATION", "Task parent references form a cycle.")
		}
	}
	return nil
}

func setCreatedTaskParent(ctx context.Context, tx *sql.Tx, task *Task, parent string) error {
	linked, err := sqlite.InsertTaskParent(ctx, tx, task.Project, task.ID, parent)
	if err != nil {
		return err
	}
	if !linked {
		return fault("NOT_FOUND", "Parent task not found in this project.")
	}
	task.ParentTaskID = parent
	return nil
}
