// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type runtimeTaskEdit func(pgx.Tx, storage.RuntimeActor, storage.RuntimeTask) (event, status string, err error)

func (s *Schema) editRuntimeTask(ctx context.Context, in storage.RuntimeTaskEdit, kind string, ownerOnly bool, apply runtimeTaskEdit) (storage.RuntimeTask, error) {
	command := runtimeTaskWrite{TaskAccess: in.TaskAccess, requestID: in.RequestID, fingerprint: in.InputSHA256, kind: kind, ownerOnly: ownerOnly}
	return s.writeRuntimeTask(ctx, command, func(tx pgx.Tx, actor storage.RuntimeActor, now time.Time) error {
		current, err := runtimeTaskForEdit(ctx, tx, actor, in.TaskAccess, in.ExpectedVersion)
		if err != nil {
			return err
		}
		event, status, err := apply(tx, actor, current)
		if err != nil {
			return err
		}
		if event == "" {
			return nil
		}
		_, err = appendTaskEvent(ctx, tx, in.ProjectKey, in.TaskID, actor.ID, event, status, now)
		return err
	})
}

func runtimeTaskForEdit(ctx context.Context, tx pgx.Tx, actor storage.RuntimeActor, in storage.TaskAccess, expected int64) (storage.RuntimeTask, error) {
	current, err := runtimeTaskInTx(ctx, tx, in)
	if err != nil {
		return current, err
	}
	if current.HumanOnly && !actor.Owner {
		return current, claimFault("FORBIDDEN", "Only the Owner can edit a human-only task.")
	}
	if current.Version != expected {
		return current, claimFault("VERSION_CONFLICT", "Task version changed. Read it again before editing.")
	}
	if current.Status != "todo" && current.Status != "blocked" {
		return current, claimFault("CONFLICT", "Only todo and blocked tasks can be edited.")
	}
	return current, nil
}

func (s *Schema) UpdateRuntimeTask(ctx context.Context, in storage.RuntimeTaskUpdate) (storage.RuntimeTask, error) {
	if in.Title != nil && !validTaskText(*in.Title) || in.Description != nil && !validTaskText(*in.Description) ||
		in.Labels != nil && !validTaskText((*in.Labels)...) ||
		in.Priority != nil && (*in.Priority < math.MinInt32 || *in.Priority > math.MaxInt32) {
		return storage.RuntimeTask{}, claimFault("VALIDATION", "Invalid task metadata.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskUpdate)
	return s.editRuntimeTask(ctx, in.RuntimeTaskEdit, "edit-task", in.Status != nil || in.HumanOnly != nil,
		func(tx pgx.Tx, _ storage.RuntimeActor, current storage.RuntimeTask) (string, string, error) {
			if in.Status != nil && *in.Status == "todo" && current.Status == "blocked" {
				if err := requireRuntimeTaskReopen(ctx, tx, in.TaskAccess); err != nil {
					return "", "", err
				}
			}
			return updateRuntimeTaskFields(ctx, tx, in, current)
		})
}

func requireRuntimeTaskReopen(ctx context.Context, tx pgx.Tx, in storage.TaskAccess) error {
	var pending bool
	// Each acquisition records task_claimed with the attempt increment. Only
	// an Owner retry after the latest claim clears that attempt's guard.
	err := tx.QueryRow(ctx, `SELECT NOT (`+noOccupation+`) OR EXISTS(
		SELECT 1 FROM mantis.runner_dispatches d
		WHERE d.tenant_id=t.tenant_id AND d.project_id=t.project_id AND d.task_id=t.id AND d.attempt=t.attempt
			AND d.status IN ('failed','cancelled') AND NOT EXISTS (
				SELECT 1 FROM mantis.project_events retry
				JOIN mantis.runtime_owners o ON o.tenant_id=retry.tenant_id AND o.agent_id=retry.actor
				WHERE retry.tenant_id=t.tenant_id AND retry.project_id=t.project_id AND retry.task_id=t.id
					AND retry.kind='dispatch_retry_enabled' AND retry.status='todo'
					AND retry.cursor > (SELECT max(claim.cursor) FROM mantis.project_events claim
						WHERE claim.tenant_id=t.tenant_id AND claim.project_id=t.project_id AND claim.task_id=t.id
							AND claim.kind='task_claimed' AND claim.status='doing')))
		FROM mantis.tasks t WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.id=$3`, in.Tenant, in.Project, in.TaskID).Scan(&pending)
	if err == nil && pending {
		return claimFault("NOT_CLAIMABLE", "Use the verified Runner controls to reopen this task.")
	}
	return err
}

func updateRuntimeTaskFields(ctx context.Context, tx pgx.Tx, in storage.RuntimeTaskUpdate, current storage.RuntimeTask) (string, string, error) {
	var labels []string
	if in.Labels != nil {
		labels = *in.Labels
	}
	updated, err := tx.Exec(ctx, `UPDATE mantis.tasks SET title=COALESCE($4,title),description=COALESCE($5,description),
		priority=COALESCE($6,priority),labels=COALESCE($7,labels),human_only=COALESCE($8,human_only),
		status=COALESCE($9,status),version=version+1
		WHERE tenant_id=$1 AND project_id=$2 AND id=$3
		AND (title,description,priority,labels,human_only,status) IS DISTINCT FROM
			(COALESCE($4,title),COALESCE($5,description),COALESCE($6,priority),COALESCE($7,labels),COALESCE($8,human_only),COALESCE($9,status))`,
		in.Tenant, in.Project, in.TaskID, in.Title, in.Description, in.Priority, labels, in.HumanOnly, in.Status)
	if err != nil || updated.RowsAffected() == 0 {
		return "", "", err
	}
	status := current.Status
	if in.Status != nil {
		status = *in.Status
	}
	return "task_updated", status, nil
}

func (s *Schema) EditRuntimeTaskDependency(ctx context.Context, in storage.RuntimeTaskDependencyEdit) (storage.RuntimeTask, error) {
	kind := "dependency_removed"
	if in.Enabled {
		kind = "dependency_added"
	}
	return s.editRuntimeTask(ctx, in.RuntimeTaskEdit, kind, false,
		func(tx pgx.Tx, _ storage.RuntimeActor, current storage.RuntimeTask) (string, string, error) {
			changed, err := setRuntimeTaskDependency(ctx, tx, in)
			if err != nil || !changed {
				return "", "", err
			}
			if _, err := tx.Exec(ctx, `UPDATE mantis.tasks SET version=version+1 WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
				in.Tenant, in.Project, in.TaskID); err != nil {
				return "", "", err
			}
			_, err = tx.Exec(ctx, `UPDATE mantis.projects SET dependency_version=dependency_version+1 WHERE tenant_id=$1 AND id=$2`, in.Tenant, in.Project)
			return kind, current.Status, err
		})
}

func setRuntimeTaskDependency(ctx context.Context, tx pgx.Tx, in storage.RuntimeTaskDependencyEdit) (bool, error) {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND id=$3)`,
		in.Tenant, in.Project, in.PrerequisiteID).Scan(&exists); err != nil {
		return false, err
	}
	if !exists {
		return false, claimFault("NOT_FOUND", "Prerequisite task not found in the project.")
	}
	if !in.Enabled {
		updated, err := tx.Exec(ctx, `UPDATE mantis.task_dependencies SET enabled=false
			WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND prerequisite_id=$4 AND enabled`,
			in.Tenant, in.Project, in.TaskID, in.PrerequisiteID)
		return updated.RowsAffected() != 0, err
	}

	var cycle bool
	if err := tx.QueryRow(ctx, `WITH RECURSIVE prerequisites(id) AS (
		SELECT $4::text UNION
		SELECT d.prerequisite_id FROM mantis.task_dependencies d JOIN prerequisites p ON p.id=d.task_id
			WHERE d.tenant_id=$1 AND d.project_id=$2 AND d.enabled
	) SELECT EXISTS(SELECT 1 FROM prerequisites WHERE id=$3)`, in.Tenant, in.Project, in.TaskID, in.PrerequisiteID).Scan(&cycle); err != nil {
		return false, err
	}
	if cycle {
		return false, claimFault("DEPENDENCY_CYCLE", "This prerequisite would create a dependency cycle.")
	}
	// Preserve the source of a disabled checklist edge when re-enabling it.
	updated, err := tx.Exec(ctx, `INSERT INTO mantis.task_dependencies AS d(tenant_id,project_id,task_id,prerequisite_id,source)
		VALUES($1,$2,$3,$4,'manual') ON CONFLICT(tenant_id,project_id,task_id,prerequisite_id)
		DO UPDATE SET enabled=true WHERE NOT d.enabled`, in.Tenant, in.Project, in.TaskID, in.PrerequisiteID)
	return updated.RowsAffected() != 0, err
}

func (s *Schema) ReorderRuntimeTask(ctx context.Context, in storage.RuntimeTaskReorder) (storage.RuntimeTask, error) {
	return s.editRuntimeTask(ctx, in.RuntimeTaskEdit, "reorder-task", false,
		func(tx pgx.Tx, actor storage.RuntimeActor, task storage.RuntimeTask) (string, string, error) {
			anchor, err := runtimeTaskForEdit(ctx, tx, actor, storage.TaskAccess{ProjectKey: in.ProjectKey, TaskID: in.AnchorID}, in.ExpectedAnchorVersion)
			if err != nil {
				return "", "", err
			}
			if task.Change != anchor.Change || task.Status != anchor.Status || task.Priority != anchor.Priority ||
				(task.Attempt > 0) != (anchor.Attempt > 0) || task.HumanOnly != anchor.HumanOnly {
				return "", "", claimFault("CONFLICT", "Reorder tasks in the same plan, status, priority, attempt group and assignment mode.")
			}
			changed, err := reorderRuntimeTaskGroup(ctx, tx, in, task)
			if err != nil || !changed {
				return "", "", err
			}
			return "task_reordered", task.Status, nil
		})
}

func reorderRuntimeTaskGroup(ctx context.Context, tx pgx.Tx, in storage.RuntimeTaskReorder, task storage.RuntimeTask) (bool, error) {
	rows, err := tx.Query(ctx, `SELECT id,position FROM mantis.tasks
		WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND status=$4 AND priority=$5
			AND (attempt>0)=$6 AND human_only=$7 ORDER BY position,id`,
		in.Tenant, in.Project, task.Change, task.Status, task.Priority, task.Attempt > 0, task.HumanOnly)
	if err != nil {
		return false, err
	}
	group, err := pgx.CollectRows(rows, pgx.RowToStructByPos[storage.TaskQueuePosition])
	if err != nil {
		return false, err
	}
	changes, found := storage.ReorderTaskPositions(group, in.TaskID, in.AnchorID, in.Side)
	if !found {
		return false, claimFault("CONFLICT", "The task order changed. Refresh the board.")
	}
	if len(changes) == 0 {
		return false, nil
	}
	ids := make([]string, 0, len(changes))
	positions := make([]int64, 0, len(changes))
	for _, row := range changes {
		ids = append(ids, row.ID)
		positions = append(positions, row.Position)
	}
	_, err = tx.Exec(ctx, `UPDATE mantis.tasks t SET position=p.position,version=t.version+1
		FROM unnest($3::text[],$4::bigint[]) AS p(id,position) WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.id=p.id`,
		in.Tenant, in.Project, ids, positions)
	return true, err
}
