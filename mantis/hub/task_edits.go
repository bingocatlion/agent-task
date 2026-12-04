package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

// UpdateTask applies an optimistic edit to unclaimed todo or blocked work.
func (s *Store) UpdateTask(ctx context.Context, actor Actor, in UpdateTaskInput) (TaskDetail, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	ctx, err := authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, storage.CredentialTaskUpdate)
	if err != nil {
		return TaskDetail{}, err
	}
	if err := validateTaskUpdate(actor, in); err != nil {
		return TaskDetail{}, err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return TaskDetail{}, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "edit-task", RequestID: in.RequestID}
	return executeTaskCommand(ctx, s, actor, key, payload, func(tx *sql.Tx, now int64) (TaskDetail, error) {
		current, err := taskForEdit(ctx, tx, actor, in.TaskEditInput)
		if err != nil {
			return TaskDetail{}, err
		}
		updated := applyTaskEdit(current, in)
		if updated.Status != current.Status && updated.Status == "todo" {
			if err := requireSettledTaskDispatch(ctx, tx, in.Project, in.TaskID); err != nil {
				return TaskDetail{}, err
			}
		}
		if updated.Title != current.Title || updated.Description != current.Description || updated.Priority != current.Priority ||
			updated.HumanOnly != current.HumanOnly || updated.Status != current.Status || !slices.Equal(updated.Labels, current.Labels) {
			if err := storeTaskEdit(ctx, tx, updated); err != nil {
				return TaskDetail{}, err
			}
			if err := event(ctx, tx, in.Project, in.TaskID, actor.ID, "task_updated", updated.Status, now); err != nil {
				return TaskDetail{}, err
			}
		}
		return taskInTx(ctx, tx, in.Project, in.TaskID)
	})
}

func validateTaskUpdate(actor Actor, in UpdateTaskInput) error {
	if err := validateTaskEdit(in.TaskEditInput); err != nil {
		return err
	}
	if (in.Status != nil || in.HumanOnly != nil) && !actor.Owner {
		return fault("FORBIDDEN", "Only the Owner can edit task status or human-only routing.")
	}
	if in.Title != nil && !validTaskTitle(*in.Title) ||
		in.Description != nil && len(*in.Description) > maxTaskDescription ||
		in.Labels != nil && !validTaskLabels(*in.Labels) ||
		in.Status != nil && *in.Status != "todo" && *in.Status != "blocked" {
		return fault("VALIDATION", "Invalid task metadata or status.")
	}
	return nil
}

// applyTaskEdit overlays only fields present in the public partial update.
func applyTaskEdit(task Task, in UpdateTaskInput) Task {
	if in.Title != nil {
		task.Title = *in.Title
	}
	if in.Description != nil {
		task.Description = *in.Description
	}
	if in.Priority != nil {
		task.Priority = *in.Priority
	}
	if in.Labels != nil {
		task.Labels = normalizeTaskLabels(*in.Labels)
	}
	if in.Status != nil {
		task.Status = *in.Status
	}
	if in.HumanOnly != nil {
		task.HumanOnly = *in.HumanOnly
	}
	return task
}

// requireSettledTaskDispatch keeps manual transitions from orphaning an
// external execution that can still finish or create a duplicate run.
func requireSettledTaskDispatch(ctx context.Context, tx *sql.Tx, project, id string) error {
	active, err := sqlite.TaskDispatchActive(ctx, tx, project, id)
	if err != nil {
		return err
	}
	if active {
		return fault("NOT_CLAIMABLE", "Reconcile the active execution before moving this task.")
	}
	return nil
}

// storeTaskEdit advances the version once for all changed metadata.
func storeTaskEdit(ctx context.Context, tx *sql.Tx, task Task) error {
	return sqlite.UpdateTaskMetadata(ctx, tx, storage.RuntimeTask{
		Project: task.Project, ID: task.ID, Title: task.Title, Description: task.Description,
		Priority: task.Priority, Labels: normalizeTaskLabels(task.Labels), HumanOnly: task.HumanOnly, Status: task.Status,
	})
}

// AddTaskDependency requires the edited task revision and rejects cycles.
func (s *Store) AddTaskDependency(ctx context.Context, actor Actor, in TaskDependencyInput) (TaskDetail, error) {
	return s.editTaskDependency(ctx, actor, in, true)
}

// RemoveTaskDependency retains the original OpenSpec edge for future imports.
func (s *Store) RemoveTaskDependency(ctx context.Context, actor Actor, in TaskDependencyInput) (TaskDetail, error) {
	return s.editTaskDependency(ctx, actor, in, false)
}

// editTaskDependency commits the edge, revision and project event together.
func (s *Store) editTaskDependency(ctx context.Context, actor Actor, in TaskDependencyInput, enabled bool) (TaskDetail, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	if err := validateTaskEdit(in.TaskEditInput); err != nil {
		return TaskDetail{}, err
	}
	if !validID(in.PrerequisiteID) {
		return TaskDetail{}, fault("VALIDATION", "A valid prerequisite identifier is required.")
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return TaskDetail{}, err
	}
	kind := "dependency_removed"
	if enabled {
		kind = "dependency_added"
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: kind, RequestID: in.RequestID}
	return executeTaskCommand(ctx, s, actor, key, payload, func(tx *sql.Tx, now int64) (TaskDetail, error) {
		task, err := taskForEdit(ctx, tx, actor, in.TaskEditInput)
		if err != nil {
			return TaskDetail{}, err
		}
		changed, err := setManualDependency(ctx, tx, in.Project, in.TaskID, in.PrerequisiteID, enabled)
		if err != nil {
			return TaskDetail{}, err
		}
		if changed {
			if err := sqlite.BumpTaskVersion(ctx, tx, in.Project, in.TaskID); err != nil {
				return TaskDetail{}, err
			}
			if err := event(ctx, tx, in.Project, in.TaskID, actor.ID, kind, task.Status, now); err != nil {
				return TaskDetail{}, err
			}
		}
		return taskInTx(ctx, tx, in.Project, in.TaskID)
	})
}

// validateTaskEdit requires a concrete task revision instead of blind overwrites.
func validateTaskEdit(in TaskEditInput) error {
	if !validID(in.TaskID) || in.ExpectedVersion <= 0 {
		return fault("VALIDATION", "A valid task ID and positive expected version are required.")
	}
	if in.RequestID != "" && !validID(in.RequestID) {
		return fault("VALIDATION", "Provide a valid request ID.")
	}
	return nil
}

// taskForEdit reads the version and current routing under the SQLite write lock.
func taskForEdit(ctx context.Context, tx *sql.Tx, actor Actor, in TaskEditInput) (Task, error) {
	task, err := readSQLiteTask(ctx, tx, in.Project, in.TaskID)
	if err != nil {
		return Task{}, err
	}
	if task.HumanOnly && !actor.Owner {
		return Task{}, fault("FORBIDDEN", "Only the Owner can edit a human-only task.")
	}
	if task.Version != in.ExpectedVersion {
		return Task{}, fault("VERSION_CONFLICT", "Task version changed. Read it again before editing.")
	}
	if task.Status != "todo" && task.Status != "blocked" {
		return Task{}, fault("CONFLICT", "Only todo and blocked tasks can be edited.")
	}
	return task, nil
}

// setManualDependency retains disabled source edges for idempotent import.
// The effective graph is validated inside the same write transaction.
func setManualDependency(ctx context.Context, tx *sql.Tx, project, task, prerequisite string, enabled bool) (bool, error) {
	err := sqlite.CheckTaskExists(ctx, tx, project, prerequisite)
	if errors.Is(err, sql.ErrNoRows) {
		return false, fault("NOT_FOUND", "Prerequisite task not found in the project.")
	}
	if err != nil {
		return false, err
	}
	if enabled {
		if err := requireAcyclicPrerequisite(ctx, tx, project, task, prerequisite); err != nil {
			return false, err
		}
	}
	return sqlite.SetManualTaskDependency(ctx, tx, task, prerequisite, enabled)
}

func requireAcyclicPrerequisite(ctx context.Context, tx *sql.Tx, project, task, prerequisite string) error {
	cyclic, err := sqlite.TaskDependencyCycle(ctx, tx, project, task, prerequisite)
	if err != nil {
		return err
	}
	if cyclic {
		return fault("DEPENDENCY_CYCLE", "This prerequisite would create a dependency cycle.")
	}
	return nil
}
