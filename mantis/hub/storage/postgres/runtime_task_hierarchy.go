// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeTaskHierarchyWriter = (*Schema)(nil)

func (s *Schema) RuntimeTaskHierarchyReady(ctx context.Context) (bool, error) {
	audit, err := s.Audit(ctx)
	return err == nil && audit.Version >= taskHierarchySchemaVersion &&
		audit.Version == audit.TargetVersion && len(audit.Pending) == 0, err
}

func (s *Schema) CreateRuntimeTaskHierarchy(ctx context.Context, in storage.RuntimeTaskHierarchyBatch) ([]storage.RuntimeTask, error) {
	if err := storage.ValidateRuntimeTaskBatch(in.RuntimeTaskBatch); err != nil {
		return nil, err
	}
	if err := validateRuntimeTaskParents(in); err != nil {
		return nil, err
	}
	parents := slices.Clone(in.Parents)
	slices.SortFunc(parents, func(a, b storage.RuntimeTaskParent) int { return cmp.Compare(a.ChildRef, b.ChildRef) })
	return s.createRuntimeTaskBatchOn(ctx, s.pool, in.RuntimeTaskBatch, parents)
}

func validateRuntimeTaskParents(in storage.RuntimeTaskHierarchyBatch) error {
	if len(in.Parents) == 0 || len(in.Parents) > len(in.Drafts) {
		return claimFault("VALIDATION", "Supply one parent per hierarchy draft.")
	}
	drafts := make(map[string]bool, len(in.Drafts))
	for _, draft := range in.Drafts {
		drafts[draft.Ref] = true
	}
	parents := make(map[string]string, len(in.Parents))
	for _, ref := range in.Parents {
		if _, duplicate := parents[ref.ChildRef]; duplicate || !drafts[ref.ChildRef] {
			return claimFault("VALIDATION", "A child draft is missing or has multiple parents.")
		}
		if ref.ParentRef != "" {
			if ref.ParentTaskID != "" || !drafts[ref.ParentRef] {
				return claimFault("VALIDATION", "A valid parent draft is required.")
			}
		} else if !identifier.MatchString(ref.ParentTaskID) {
			return claimFault("VALIDATION", "A valid parent task is required.")
		}
		parents[ref.ChildRef] = ref.ParentRef
	}
	const active, complete = 1, 2
	state := make(map[string]int, len(parents))
	var acyclic func(string) bool
	acyclic = func(ref string) bool {
		switch state[ref] {
		case active:
			return false
		case complete:
			return true
		}
		state[ref] = active
		parent := parents[ref]
		if parent != "" && !acyclic(parent) {
			return false
		}
		state[ref] = complete
		return true
	}
	for ref := range parents {
		if !acyclic(ref) {
			return claimFault("VALIDATION", "Task parent references form a cycle.")
		}
	}
	return nil
}

func hierarchyTaskCreationFingerprint(payload string, parents []storage.RuntimeTaskParent) (string, error) {
	raw, err := json.Marshal(struct {
		InputSHA256 string
		Parents     []storage.RuntimeTaskParent
	}{payload, parents})
	if err != nil {
		return "", err
	}
	return credentialDigest(string(raw)), nil
}

func insertRuntimeTaskParents(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, tasks []storage.RuntimeTask,
	ids map[string]string, refs []storage.RuntimeTaskParent,
) error {
	children, parents := make([]string, 0, len(refs)), make([]string, 0, len(refs))
	byChild := make(map[string]string, len(refs))
	for _, ref := range refs {
		child, parent := ids[ref.ChildRef], ref.ParentTaskID
		if ref.ParentRef != "" {
			parent = ids[ref.ParentRef]
		}
		children, parents = append(children, child), append(parents, parent)
		byChild[child] = parent
	}
	inserted, err := tx.Exec(ctx, `INSERT INTO mantis.task_hierarchy(tenant_id,project_id,child_task_id,parent_task_id)
		SELECT $1,$2,edge.child_task_id,t.id FROM unnest($3::text[],$4::text[]) AS edge(child_task_id,parent_task_id)
		JOIN mantis.tasks t ON (t.tenant_id,t.project_id,t.id)=($1,$2,edge.parent_task_id)`,
		key.Tenant, key.Project, children, parents)
	var constraint *pgconn.PgError
	if errors.As(err, &constraint) && constraint.Code == "23503" && constraint.ConstraintName == "task_hierarchy_parent_fk" {
		return claimFault("NOT_FOUND", "Parent task not found in this project.")
	}
	if err != nil {
		return err
	}
	if inserted.RowsAffected() != int64(len(refs)) {
		return claimFault("NOT_FOUND", "Parent task not found in this project.")
	}
	for i := range tasks {
		if parent := byChild[tasks[i].ID]; parent != "" {
			tasks[i].Hierarchy = &storage.TaskHierarchy{Parent: parent}
		}
	}
	return nil
}

// Children outside a requested change still contribute to the direct summary
// of a parent returned from that change. Both endpoints remain in the project.
const runtimeTaskHierarchyRowsSQL = `WITH anchors AS NOT MATERIALIZED (
	SELECT id FROM mantis.tasks WHERE (tenant_id,project_id)=($1,$2) AND change_key=$3
)
SELECT h.child_task_id,h.parent_task_id,0,0,0,0,0 FROM mantis.task_hierarchy h
	WHERE (h.tenant_id,h.project_id)=($1,$2) AND ($3='' OR h.child_task_id IN (SELECT id FROM anchors))
UNION ALL
SELECT h.parent_task_id,'',count(*) FILTER (WHERE t.status='todo'),count(*) FILTER (WHERE t.status='doing'),
	count(*) FILTER (WHERE t.status='review'),count(*) FILTER (WHERE t.status='done'),count(*) FILTER (WHERE t.status='blocked')
	FROM mantis.task_hierarchy h JOIN mantis.tasks t ON (t.tenant_id,t.project_id,t.id)=(h.tenant_id,h.project_id,h.child_task_id)
	WHERE (h.tenant_id,h.project_id)=($1,$2) AND ($3='' OR h.parent_task_id IN (SELECT id FROM anchors))
	GROUP BY h.parent_task_id`

const runtimeTaskHierarchyPointSQL = `SELECT NULLIF(jsonb_strip_nulls(jsonb_build_object(
	'Parent',(SELECT h.parent_task_id FROM mantis.task_hierarchy h WHERE (h.tenant_id,h.project_id,h.child_task_id)=($1,$2,$3)),
	'Todo',NULLIF(count(*) FILTER (WHERE t.status='todo'),0),
	'Doing',NULLIF(count(*) FILTER (WHERE t.status='doing'),0),
	'Review',NULLIF(count(*) FILTER (WHERE t.status='review'),0),
	'Done',NULLIF(count(*) FILTER (WHERE t.status='done'),0),
	'Blocked',NULLIF(count(*) FILTER (WHERE t.status='blocked'),0)
)), '{}'::jsonb) FROM mantis.task_hierarchy h JOIN mantis.tasks t
	ON (t.tenant_id,t.project_id,t.id)=(h.tenant_id,h.project_id,h.child_task_id)
	WHERE (h.tenant_id,h.project_id,h.parent_task_id)=($1,$2,$3)`

func attachRuntimeTaskHierarchy(rows pgx.Rows, tasks []storage.RuntimeTask) error {
	defer rows.Close()
	var byID map[string]*storage.RuntimeTask
	for rows.Next() {
		if byID == nil {
			byID = make(map[string]*storage.RuntimeTask, len(tasks))
			for i := range tasks {
				byID[tasks[i].ID] = &tasks[i]
			}
		}
		var id string
		var entry storage.TaskHierarchy
		if err := rows.Scan(&id, &entry.Parent, &entry.Todo, &entry.Doing, &entry.Review, &entry.Done, &entry.Blocked); err != nil {
			return err
		}
		task := byID[id]
		if task == nil {
			continue
		}
		if task.Hierarchy == nil {
			task.Hierarchy = &entry
		} else if entry.Parent != "" {
			task.Hierarchy.Parent = entry.Parent
		} else {
			entry.Parent = task.Hierarchy.Parent
			task.Hierarchy = &entry
		}
	}
	return rows.Err()
}

func loadRuntimeTaskHierarchy(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, change string, tasks []storage.RuntimeTask) error {
	if len(tasks) == 0 {
		return nil
	}
	rows, err := tx.Query(ctx, runtimeTaskHierarchyRowsSQL, key.Tenant, key.Project, change)
	if err != nil {
		return err
	}
	return attachRuntimeTaskHierarchy(rows, tasks)
}

// A cross-engine return must preserve both native edges and the acknowledged
// creation results, even if a later task deletion removed every edge.
func requireTaskHierarchyReturnSupport(ctx context.Context, tx pgx.Tx, version int) error {
	if version < taskHierarchySchemaVersion {
		return nil
	}
	var present bool
	err := tx.QueryRow(ctx, `WITH receipts AS MATERIALIZED (
		SELECT convert_from(body,'UTF8')::jsonb AS item FROM mantis.command_receipts WHERE kind IN ('create-task','create-tasks')
	) SELECT EXISTS(SELECT 1 FROM mantis.task_hierarchy)
		OR EXISTS(SELECT 1 FROM receipts WHERE CASE jsonb_typeof(item)
			WHEN 'object' THEN item ? 'Hierarchy'
			WHEN 'array' THEN EXISTS(SELECT 1 FROM jsonb_array_elements(item) AS entry(task) WHERE task ? 'Hierarchy')
			ELSE false END)`).Scan(&present)
	if err != nil {
		return err
	}
	if present {
		return claimFault("CUTOVER_INCOMPLETE", "The destination does not yet support PostgreSQL native task hierarchy and its original receipts.")
	}
	return nil
}
