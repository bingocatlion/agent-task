// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"

	"mantis.local/mantis/hub/storage"
)

func (s *Store) editRuntimeTask(ctx context.Context, in storage.RuntimeTaskEdit, kind string, ownerOnly bool, apply taskCommandApply) (storage.RuntimeTask, error) {
	if in.ExpectedVersion <= 0 {
		return storage.RuntimeTask{}, fault("VALIDATION", "A positive task version is required.")
	}
	command := taskCommand{TaskAccess: in.TaskAccess, kind: kind, requestID: in.RequestID, fingerprint: in.InputSHA256, ownerOnly: ownerOnly}
	return s.executeTaskCommand(ctx, command, func(ctx context.Context, actor storage.RuntimeActor, project *projectState, task *taskDocument) error {
		if err := checkTaskForEdit(task.Value, actor, in.ExpectedVersion); err != nil {
			return err
		}
		return apply(ctx, actor, project, task)
	})
}

func checkTaskForEdit(row storage.RuntimeTask, actor storage.RuntimeActor, expected int64) error {
	if row.HumanOnly && !actor.Owner {
		return fault("FORBIDDEN", "Only the Owner can edit a human-only task.")
	}
	if row.Version != expected {
		return taskVersionConflict()
	}
	if row.Status != "todo" && row.Status != "blocked" {
		return fault("CONFLICT", "Only todo and blocked tasks can be edited.")
	}
	return nil
}

// UpdateRuntimeTask applies a versioned metadata edit to an unclaimed task.
func (s *Store) UpdateRuntimeTask(ctx context.Context, in storage.RuntimeTaskUpdate) (storage.RuntimeTask, error) {
	if !storage.ValidRuntimeTaskUpdateFields(in) {
		return storage.RuntimeTask{}, fault("VALIDATION", "Invalid task metadata or status.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskUpdate)
	return s.editRuntimeTask(ctx, in.RuntimeTaskEdit, "edit-task", in.Status != nil || in.HumanOnly != nil,
		func(ctx context.Context, actor storage.RuntimeActor, project *projectState, task *taskDocument) error {
			row := &task.Value
			if in.Status != nil && *in.Status == "todo" && row.Status == "blocked" && (task.Runner != nil || task.RunnerRetry) {
				return fault("NOT_CLAIMABLE", "Use verified Runner controls to reopen this task.")
			}
			if !storage.ApplyRuntimeTaskUpdate(row, in) {
				return nil
			}
			return s.publishTaskEdit(ctx, project, task, actor.ID, "task_updated")
		})
}

func (s *Store) publishTaskEdit(ctx context.Context, project *projectState, task *taskDocument, actor, kind string) error {
	if task.Value.Version == math.MaxInt64 {
		return errors.New("MongoDB task version is exhausted")
	}
	task.Value.Version++
	if err := s.writeLeaseTask(ctx, *task); err != nil {
		return err
	}
	return s.appendLeaseEvent(ctx, project, task.ID.Task, actor, kind, task.Value.Status)
}
