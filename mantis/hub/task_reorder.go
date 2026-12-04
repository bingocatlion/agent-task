// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

// TaskReorderInput moves one task relative to another in the same queue group.
type TaskReorderInput struct {
	TaskEditInput
	AnchorID              string `json:"anchor_id"`
	ExpectedAnchorVersion int64  `json:"expected_anchor_version"`
	Side                  string `json:"side"`
}

func (s *Store) ReorderTask(ctx context.Context, actor Actor, in TaskReorderInput) (TaskDetail, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	if err := validateTaskReorder(in); err != nil {
		return TaskDetail{}, err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return TaskDetail{}, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "reorder-task", RequestID: in.RequestID}
	return executeTaskCommand(ctx, s, actor, key, payload, func(tx *sql.Tx, now int64) (TaskDetail, error) {
		task, err := taskForEdit(ctx, tx, actor, in.TaskEditInput)
		if err != nil {
			return TaskDetail{}, err
		}
		anchor, err := taskForEdit(ctx, tx, actor, TaskEditInput{
			Project: in.Project, TaskID: in.AnchorID, ExpectedVersion: in.ExpectedAnchorVersion,
		})
		if err != nil {
			return TaskDetail{}, err
		}
		if task.Change != anchor.Change || task.Status != anchor.Status || task.Priority != anchor.Priority ||
			(task.Attempt > 0) != (anchor.Attempt > 0) || task.HumanOnly != anchor.HumanOnly {
			return TaskDetail{}, fault("CONFLICT", "Reorder tasks in the same plan, status, priority, attempt group and assignment mode.")
		}
		changed, err := reorderTaskGroup(ctx, tx, task, anchor.ID, in.Side)
		if err != nil {
			return TaskDetail{}, err
		}
		if changed {
			if err := event(ctx, tx, task.Project, task.ID, actor.ID, "task_reordered", task.Status, now); err != nil {
				return TaskDetail{}, err
			}
		}
		return taskInTx(ctx, tx, task.Project, task.ID)
	})
}

func validateTaskReorder(in TaskReorderInput) error {
	if err := validateTaskEdit(in.TaskEditInput); err != nil {
		return err
	}
	if !validID(in.RequestID) || !validID(in.AnchorID) || in.AnchorID == in.TaskID || in.ExpectedAnchorVersion <= 0 ||
		(in.Side != "before" && in.Side != "after") {
		return fault("VALIDATION", "A request ID, another task with its current version, and a side are required.")
	}
	return nil
}

func reorderTaskGroup(ctx context.Context, tx *sql.Tx, task Task, anchorID, side string) (bool, error) {
	group, err := sqlite.ReadTaskQueueGroup(ctx, tx, storage.RuntimeTask{
		Project: task.Project, Change: task.Change, Status: task.Status, Priority: task.Priority,
		Attempt: int64(task.Attempt), HumanOnly: task.HumanOnly,
	})
	if err != nil {
		return false, err
	}
	changes, found := storage.ReorderTaskPositions(group, task.ID, anchorID, side)
	if !found {
		return false, fault("CONFLICT", "The task order changed. Refresh the board.")
	}
	return len(changes) > 0, sqlite.SetTaskQueuePositions(ctx, tx, task.Project, changes)
}
