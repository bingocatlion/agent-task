// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"math"

	"mantis.local/mantis/hub/storage"
)

const editTaskCommand = "edit-task"

var _ storage.RuntimeTaskCommands = (*TenantStore)(nil)

// UpdateRuntimeTask commits a versioned edit with the matching event and receipt.
func (s *TenantStore) UpdateRuntimeTask(ctx context.Context, in storage.RuntimeTaskUpdate) (storage.RuntimeTask, error) {
	if !storage.ValidRuntimeTaskUpdateFields(in) {
		return storage.RuntimeTask{}, runtimeFault("VALIDATION", "Invalid task metadata or status.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskUpdate)
	return s.editRuntimeTask(ctx, in.RuntimeTaskEdit, editTaskCommand, in.Status != nil || in.HumanOnly != nil,
		func(tx *runtimeMutation, held *heldTask) error {
			if held.row.RunnerRetry && in.Status != nil && *in.Status == "todo" {
				return runnerOccupied()
			}
			if !storage.ApplyRuntimeTaskUpdate(&held.row, in) {
				return nil
			}
			return tx.publishTaskEdit(held, "task_updated")
		})
}

func (s *TenantStore) editRuntimeTask(ctx context.Context, in storage.RuntimeTaskEdit, kind string, ownerOnly bool,
	apply func(*runtimeMutation, *heldTask) error) (storage.RuntimeTask, error) {
	if !validTaskAccess(in.TaskAccess) || in.ExpectedVersion < 1 ||
		(in.RequestID != "" && (!storage.ValidRuntimeIdentifier(in.RequestID) || !validNodeRef(in.InputSHA256))) {
		return storage.RuntimeTask{}, runtimeFault("VALIDATION", "Supply a valid task and a positive expected version.")
	}
	cmd := taskWriteCommand{TaskAccess: in.TaskAccess, kind: kind, request: in.RequestID,
		fingerprint: in.InputSHA256, ownerOnly: ownerOnly}
	return s.writeRuntimeTask(ctx, cmd, func(tx *runtimeMutation, held *heldTask) error {
		if err := validateEditableTask(held.row, held.actor, in.ExpectedVersion); err != nil {
			return err
		}
		if err := apply(tx, held); err != nil {
			return err
		}
		return refreshTaskDependencies(ctx, tx.snapshot, held.project, &held.row)
	})
}

func validateEditableTask(row storage.RuntimeTask, actor storage.RuntimeActor, expected int64) error {
	if row.HumanOnly && !actor.Owner {
		return runtimeFault("FORBIDDEN", "Only the Owner can edit a human-only task.")
	}
	if row.Version != expected {
		return runtimeFault("VERSION_CONFLICT", "Task version changed. Read it again before editing.")
	}
	if row.Status != "todo" && row.Status != "blocked" {
		return runtimeFault("CONFLICT", "Only todo and blocked tasks can be edited.")
	}
	return nil
}

func (tx *runtimeMutation) publishTaskEdit(held *heldTask, event string) error {
	if held.row.Version == math.MaxInt64 {
		return errors.New("ScyllaDB task version is exhausted")
	}
	held.row.Version++
	if err := tx.put(taskRecordKey(held.project.ID, held.row.ID), held.row); err != nil {
		return err
	}
	if err := tx.event(&held.project, storage.RuntimeProjectEvent{TaskID: held.row.ID, Actor: held.actor.ID,
		Kind: event, Status: held.row.Status, At: held.at}); err != nil {
		return err
	}
	return tx.put("project/"+held.project.ID, held.project)
}
