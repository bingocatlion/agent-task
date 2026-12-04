// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"math"

	"mantis.local/mantis/hub/storage"
)

const reorderTaskCommand = "reorder-task"
const taskReorderedEvent = "task_reordered"

// ReorderRuntimeTask moves a task relative to a current anchor within one queue group.
func (s *TenantStore) ReorderRuntimeTask(ctx context.Context, in storage.RuntimeTaskReorder) (storage.RuntimeTask, error) {
	if !storage.ValidRuntimeIdentifier(in.RequestID) || !storage.ValidRuntimeIdentifier(in.AnchorID) ||
		in.AnchorID == in.TaskID || in.ExpectedAnchorVersion < 1 || (in.Side != "before" && in.Side != "after") {
		return storage.RuntimeTask{}, runtimeFault("VALIDATION", "A request ID, another task with its current version, and a side are required.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return s.editRuntimeTask(ctx, in.RuntimeTaskEdit, reorderTaskCommand, false, func(tx *runtimeMutation, held *heldTask) error {
		anchor, err := loadTaskRecord(ctx, tx.snapshot, in.Project, in.AnchorID)
		if err != nil {
			return err
		}
		if err := validateEditableTask(anchor, held.actor, in.ExpectedAnchorVersion); err != nil {
			return err
		}
		if !sameTaskQueue(held.row, anchor) {
			return runtimeFault("CONFLICT", "Reorder tasks in the same plan, status, priority, attempt group and assignment mode.")
		}
		return tx.reorderRuntimeTasks(ctx, held, in)
	})
}

func sameTaskQueue(a, b storage.RuntimeTask) bool {
	return a.Change == b.Change && a.Status == b.Status && a.Priority == b.Priority &&
		(a.Attempt > 0) == (b.Attempt > 0) && a.HumanOnly == b.HumanOnly
}

func (tx *runtimeMutation) reorderRuntimeTasks(ctx context.Context, held *heldTask, in storage.RuntimeTaskReorder) error {
	positions, err := projectTaskPositions(ctx, tx.snapshot, held.project, true)
	if err != nil {
		return err
	}
	if err := prefetchProjectTaskRecords(ctx, tx.snapshot, held.project.ID, positions); err != nil {
		return err
	}
	tasks, err := loadProjectTasks(ctx, tx.snapshot, held.project, positions)
	if err != nil {
		return err
	}
	// Existing slots are unique even when one checklist import shares a cursor.
	// The shared reorder function rotates the selected group's indexes only.
	group := make([]storage.TaskQueuePosition, 0)
	byID := make(map[string]storage.RuntimeTask)
	for i, task := range tasks {
		if sameTaskQueue(held.row, task.row) {
			if _, found := byID[task.row.ID]; found {
				return ErrNodeIntegrity
			}
			byID[task.row.ID] = task.row
			group = append(group, storage.TaskQueuePosition{ID: task.row.ID, Position: int64(i)})
		}
	}
	moves, found := storage.ReorderTaskPositions(group, in.TaskID, in.AnchorID, in.Side)
	if !found {
		return runtimeFault("CONFLICT", "The task order changed. Refresh the board.")
	}
	if len(moves) == 0 {
		return nil
	}
	if err := applyTaskOrderMoves(positions, moves, held.row.ID); err != nil {
		return err
	}
	for _, move := range moves {
		if move.ID == held.row.ID {
			continue // publishTaskEdit advances the moved task with its event.
		}
		row := byID[move.ID]
		if row.Version == math.MaxInt64 {
			return errors.New("ScyllaDB task version is exhausted")
		}
		row.Version++
		if err := tx.put(taskRecordKey(held.project.ID, row.ID), row); err != nil {
			return err
		}
	}
	if err := tx.publishTaskEdit(held, taskReorderedEvent); err != nil {
		return err
	}
	if err := tx.writeTaskOrderEvent(held.project, moves); err != nil {
		return err
	}
	return tx.updateTaskDirectoryOrder(ctx, held.project.ID, positions, moves)
}

func (tx *runtimeMutation) updateTaskDirectoryOrder(ctx context.Context, project string, positions []taskPosition, moves []storage.TaskQueuePosition) error {
	count, indexed, err := record[int](ctx, tx.snapshot, taskDirectoryKey(project))
	if err != nil {
		return err
	}
	if !indexed {
		return tx.writeTaskDirectory(project, 0, positions)
	}
	if count != len(positions) {
		return ErrNodeIntegrity
	}
	previous := -1
	for _, move := range moves {
		index := int(move.Position)
		start := index - index%taskPositionPageSize
		if start != previous {
			if err := tx.put(taskDirectoryPageKey(project, start), positions[start:min(start+taskPositionPageSize, count)]); err != nil {
				return err
			}
			previous = start
		}
	}
	return nil
}
