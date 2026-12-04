// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) CreateRuntimeTasks(ctx context.Context, in storage.RuntimeTaskBatch) ([]storage.RuntimeTask, error) {
	fingerprint, single, err := in.CreationReceiptFingerprint()
	if err != nil {
		return nil, err
	}

	var out []storage.RuntimeTask
	err = taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, expires, err := lookupRuntimeActor(ctx, tx, in.Tenant, in.Credential)
		if err != nil {
			return err
		}
		if !actor.Owner && (actor.Project != in.Project || actor.Scope == "read" || actor.Reviewer ||
			slices.ContainsFunc(in.Drafts, func(d storage.RuntimeTaskDraft) bool { return d.HumanOnly })) {
			return claimFault("FORBIDDEN", "Write permission is required for these tasks.")
		}
		_, now, err := lockTaskProject(ctx, tx, in.ProjectKey)
		if err != nil {
			return err
		}
		if !expires.After(now) {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		// Keep single and batch commands in the same durable key namespace.
		key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "create-task", RequestID: in.RequestID}
		receipts := commandReceipts{tx: tx, tenant: in.Tenant}
		prior, exists, err := receipts.findTaskCommand(ctx, key, "create-tasks", scyllaCreateCommand, mongoCreateCommand, actor.Owner)
		if err != nil {
			return err
		}
		if exists {
			expected := fingerprint
			if prior.origin == taskReceiptSQLite {
				expected = in.InputSHA256
			}
			if prior.fingerprint != expected {
				return claimFault("CONFLICT", "Request ID was already used with different command parameters.")
			}
			if prior.origin == taskReceiptSQLite {
				out, err = decodeCutoverTaskBatch(in, prior.body)
				return err
			}
			if prior.origin == taskReceiptScylla {
				out, err = decodeScyllaTaskBatch(in, prior.body)
				return err
			}
			if prior.origin == taskReceiptMongo {
				if err := json.Unmarshal(prior.body, &out); err != nil {
					return err
				}
				if len(out) != len(in.Drafts) {
					return errors.New("MongoDB task receipt count differs from the original batch")
				}
				return nil
			}
			out, err = storage.DecodeNativeTaskCreationReceipt(prior.body, single)
			return err
		}
		if err := requireTaskBatchPlan(ctx, tx, in); err != nil {
			return err
		}
		if err := checkTaskBatchGraph(in.Drafts); err != nil {
			return err
		}
		out, err = insertRuntimeTaskBatch(ctx, tx, in, actor.ID, now)
		if err != nil {
			return err
		}
		var result any = out
		if single {
			result = out[0]
		}
		body, err := json.Marshal(result)
		if err != nil {
			return err
		}
		return receipts.Save(ctx, key, storage.Receipt{Fingerprint: fingerprint, Body: body})
	})
	return out, keyedCommandError(in.RequestID, err)
}

func requireTaskBatchPlan(ctx context.Context, tx pgx.Tx, in storage.RuntimeTaskBatch) error {
	if in.Change == "" {
		return nil
	}
	var exists bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.plans WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3)`,
		in.Tenant, in.Project, in.Change).Scan(&exists)
	if err == nil && !exists {
		return claimFault("NOT_FOUND", "Change not found.")
	}
	return err
}

func checkTaskBatchGraph(drafts []storage.RuntimeTaskDraft) error {
	byRef := make(map[string][]string, len(drafts))
	for _, task := range drafts {
		byRef[task.Ref] = task.DependsRefs
	}

	// Existing tasks cannot refer to unallocated IDs. Only batch references
	// can close a cycle among these new tasks.
	visiting := make(map[string]bool, len(drafts))
	var visit func(string) error
	visit = func(ref string) error {
		if active, seen := visiting[ref]; seen {
			if active {
				return claimFault("DEPENDENCY_CYCLE", "The dependency would create a cycle.")
			}
			return nil
		}
		visiting[ref] = true
		for _, prerequisite := range byRef[ref] {
			if err := visit(prerequisite); err != nil {
				return err
			}
		}
		visiting[ref] = false
		return nil
	}
	for _, task := range drafts {
		if err := visit(task.Ref); err != nil {
			return err
		}
	}
	return nil
}

func insertRuntimeTaskBatch(ctx context.Context, tx pgx.Tx, in storage.RuntimeTaskBatch, actor string, now time.Time) ([]storage.RuntimeTask, error) {
	var position int64
	err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(position),0) FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3`,
		in.Tenant, in.Project, in.Change).Scan(&position)
	if err != nil {
		return nil, err
	}
	rows := make([]storage.RuntimeTask, len(in.Drafts))
	ids := make(map[string]string, len(in.Drafts))
	for i, draft := range in.Drafts {
		position++
		id := generateTaskToken("task_")
		rows[i], err = scanRuntimeTask(tx.QueryRow(ctx, `INSERT INTO mantis.tasks
			(tenant_id,project_id,id,change_key,spec_key,title,description,fingerprint,source,position,priority,human_only,status,labels,spec_synced)
			VALUES($1,$2,$3,$4,$3,$5,$6,'','manual',$7,$8,$9,'todo',COALESCE($10,ARRAY[]::text[]),true)
			RETURNING `+runtimeTaskColumns, in.Tenant, in.Project, id, in.Change, draft.Title, draft.Description, position, draft.Priority, draft.HumanOnly, draft.Labels))
		if err != nil {
			return nil, err
		}
		ids[draft.Ref] = id
	}
	var addedDependencies bool
	for _, draft := range in.Drafts {
		id := ids[draft.Ref]
		if len(draft.DependsOn)+len(draft.DependsRefs) > 0 {
			if err := insertTaskBatchDependencies(ctx, tx, in.ProjectKey, id, draft, ids); err != nil {
				return nil, err
			}
			addedDependencies = true
		}
		if _, err := appendTaskEvent(ctx, tx, in.ProjectKey, id, actor, "task_created", "todo", now); err != nil {
			return nil, err
		}
	}
	if addedDependencies {
		if _, err := tx.Exec(ctx, `UPDATE mantis.projects SET dependency_version=dependency_version+1 WHERE tenant_id=$1 AND id=$2`, in.Tenant, in.Project); err != nil {
			return nil, err
		}
		if err := loadRuntimeProjectDependencies(ctx, tx, in.ProjectKey, rows); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func insertTaskBatchDependencies(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, id string, draft storage.RuntimeTaskDraft, ids map[string]string) error {
	prerequisites := slices.Clone(draft.DependsOn)
	for _, ref := range draft.DependsRefs {
		prerequisites = append(prerequisites, ids[ref])
	}
	slices.Sort(prerequisites)
	prerequisites = slices.Compact(prerequisites)
	inserted, err := tx.Exec(ctx, `INSERT INTO mantis.task_dependencies(tenant_id,project_id,task_id,prerequisite_id)
		SELECT tenant_id,project_id,$3,id FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND id=ANY($4::text[])`,
		key.Tenant, key.Project, id, prerequisites)
	if err == nil && inserted.RowsAffected() != int64(len(prerequisites)) {
		return claimFault("NOT_FOUND", "A task prerequisite was not found in this project.")
	}
	return err
}
