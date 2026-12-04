// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
)

func runtimeTaskCommandResult(row storage.RuntimeTask, err error) (TaskDetail, error) {
	if err != nil || len(row.ImportedResponse) == 0 {
		return runtimeTaskDetail(row), err
	}
	var original TaskDetail
	if err := json.Unmarshal(row.ImportedResponse, &original); err != nil {
		return TaskDetail{}, err
	}
	if !validID(original.ID) || !validID(original.Project) {
		return TaskDetail{}, errors.New("imported task receipt has an invalid task coordinate")
	}
	return original, nil
}

func (s *PostgresRuntime) runtimeTaskEdit(actor Actor, in TaskEditInput, payload any) (storage.RuntimeTaskEdit, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return storage.RuntimeTaskEdit{}, err
	}
	if err := validateTaskEdit(in); err != nil {
		return storage.RuntimeTaskEdit{}, err
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return storage.RuntimeTaskEdit{}, err
	}
	return storage.RuntimeTaskEdit{TaskAccess: s.taskAccess(actor, in.Project, in.TaskID),
		ExpectedVersion: in.ExpectedVersion, RequestID: in.RequestID, InputSHA256: hash(string(encoded))}, nil
}

func (s *PostgresRuntime) updateTask(ctx context.Context, actor Actor, in UpdateTaskInput) (TaskDetail, error) {
	edit, err := s.runtimeTaskEdit(actor, in.TaskEditInput, in)
	if err != nil {
		return TaskDetail{}, err
	}
	if err := validateTaskUpdate(actor, in); err != nil {
		return TaskDetail{}, err
	}
	var labels *[]string
	if in.Labels != nil {
		normalized := normalizeTaskLabels(*in.Labels)
		labels = &normalized
	}
	out, err := s.schema.UpdateRuntimeTask(ctx, storage.RuntimeTaskUpdate{RuntimeTaskEdit: edit,
		Title: in.Title, Description: in.Description, Priority: in.Priority, Labels: labels, Status: in.Status, HumanOnly: in.HumanOnly})
	return runtimeTaskCommandResult(out, err)
}

func (s *PostgresRuntime) addTaskDependency(ctx context.Context, actor Actor, in TaskDependencyInput) (TaskDetail, error) {
	return s.editTaskDependency(ctx, actor, in, true)
}

func (s *PostgresRuntime) removeTaskDependency(ctx context.Context, actor Actor, in TaskDependencyInput) (TaskDetail, error) {
	return s.editTaskDependency(ctx, actor, in, false)
}

func (s *PostgresRuntime) editTaskDependency(ctx context.Context, actor Actor, in TaskDependencyInput, enabled bool) (TaskDetail, error) {
	edit, err := s.runtimeTaskEdit(actor, in.TaskEditInput, in)
	if err != nil {
		return TaskDetail{}, err
	}
	if !validID(in.PrerequisiteID) {
		return TaskDetail{}, fault("VALIDATION", "A valid prerequisite identifier is required.")
	}
	out, err := s.schema.EditRuntimeTaskDependency(ctx, storage.RuntimeTaskDependencyEdit{
		RuntimeTaskEdit: edit, PrerequisiteID: in.PrerequisiteID, Enabled: enabled})
	return runtimeTaskCommandResult(out, err)
}

func (s *PostgresRuntime) reorderTask(ctx context.Context, actor Actor, in TaskReorderInput) (TaskDetail, error) {
	edit, err := s.runtimeTaskEdit(actor, in.TaskEditInput, in)
	if err != nil {
		return TaskDetail{}, err
	}
	if err := validateTaskReorder(in); err != nil {
		return TaskDetail{}, err
	}
	out, err := s.schema.ReorderRuntimeTask(ctx, storage.RuntimeTaskReorder{RuntimeTaskEdit: edit,
		AnchorID: in.AnchorID, ExpectedAnchorVersion: in.ExpectedAnchorVersion, Side: in.Side})
	return runtimeTaskCommandResult(out, err)
}
