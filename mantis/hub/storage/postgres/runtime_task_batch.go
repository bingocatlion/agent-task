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
	return s.createRuntimeTasksOn(ctx, s.pool, in)
}

func (s *Schema) createRuntimeTasksOn(ctx context.Context, writer transactionStarter, in storage.RuntimeTaskBatch) ([]storage.RuntimeTask, error) {
	fingerprint, single, err := in.CreationReceiptFingerprint()
	if err != nil {
		return nil, err
	}
	receiptKey := func(actor storage.RuntimeActor) storage.CommandKey {
		// Keep single and batch commands in the same durable key namespace.
		return storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "create-task", RequestID: in.RequestID}
	}
	readReceipt := func(tx pgx.Tx, actor storage.RuntimeActor) ([]storage.RuntimeTask, bool, error) {
		receipts := commandReceipts{tx: tx, tenant: in.Tenant}
		prior, found, err := receipts.findTaskCommand(ctx, receiptKey(actor), "create-tasks", scyllaCreateCommand, mongoCreateCommand, actor.Owner)
		if err != nil || !found {
			return nil, found, err
		}
		result, err := decodeRuntimeTaskBatchReceipt(prior, in, fingerprint, single)
		return result, true, err
	}

	var out []storage.RuntimeTask
	err = taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, expires, err := authorizeRuntimeTaskBatch(ctx, tx, in)
		if err != nil {
			return err
		}
		receipts := commandReceipts{tx: tx, tenant: in.Tenant}
		key := receiptKey(actor)
		args := receipts.taskCommandReceiptArgs(key, "create-tasks", scyllaCreateCommand, mongoCreateCommand, actor.Owner)
		now, prior, err := lockTaskProjectOrReadReceipt(ctx, tx, in.ProjectKey, args)
		if err != nil {
			return err
		}
		if !expires.After(now) {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		if prior != nil {
			out, err = decodeRuntimeTaskBatchReceipt(*prior, in, fingerprint, single)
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
	return recoverTaskCommandReceipt(ctx, s.pool, in.RequestID, out, err, func(tx pgx.Tx) ([]storage.RuntimeTask, error) {
		actor, expires, err := authorizeRuntimeTaskBatch(ctx, tx, in)
		if err != nil {
			return nil, err
		}
		if err := checkTaskReceiptCredential(ctx, tx, expires); err != nil {
			return nil, err
		}
		return requireTaskCommandReceipt(readReceipt(tx, actor))
	})
}

func authorizeRuntimeTaskBatch(ctx context.Context, tx pgx.Tx, in storage.RuntimeTaskBatch) (storage.RuntimeActor, time.Time, error) {
	actor, expires, err := lookupRuntimeActor(ctx, tx, in.Tenant, in.Credential)
	if err == nil && !actor.Owner && (actor.Project != in.Project || actor.Scope == "read" || actor.Reviewer ||
		slices.ContainsFunc(in.Drafts, func(d storage.RuntimeTaskDraft) bool { return d.HumanOnly })) {
		err = claimFault("FORBIDDEN", "Write permission is required for these tasks.")
	}
	return actor, expires, err
}

func decodeRuntimeTaskBatchReceipt(prior taskCommandReceipt, in storage.RuntimeTaskBatch, fingerprint string, single bool) ([]storage.RuntimeTask, error) {
	expected := fingerprint
	if prior.origin == taskReceiptSQLite {
		expected = in.InputSHA256
	}
	if prior.fingerprint != expected {
		return nil, claimFault("CONFLICT", "Request ID was already used with different command parameters.")
	}

	switch prior.origin {
	case taskReceiptSQLite:
		return decodeCutoverTaskBatch(in, prior.body)
	case taskReceiptScylla:
		return decodeScyllaTaskBatch(in, prior.body)
	case taskReceiptMongo:
		var out []storage.RuntimeTask
		if err := json.Unmarshal(prior.body, &out); err != nil {
			return out, err
		}
		if len(out) != len(in.Drafts) {
			return out, errors.New("MongoDB task receipt count differs from the original batch")
		}
		return out, nil
	default:
		return storage.DecodeNativeTaskCreationReceipt(prior.body, single)
	}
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
	var batch pgx.Batch
	for i, draft := range in.Drafts {
		position++
		id := generateTaskToken("task_")
		ids[draft.Ref] = id
		batch.Queue(`INSERT INTO mantis.tasks
			(tenant_id,project_id,id,change_key,spec_key,title,description,fingerprint,source,position,priority,human_only,status,labels,spec_synced)
			VALUES($1,$2,$3,$4,$3,$5,$6,'','manual',$7,$8,$9,'todo',COALESCE($10,ARRAY[]::text[]),true)
			RETURNING `+runtimeTaskColumns, in.Tenant, in.Project, id, in.Change, draft.Title, draft.Description, position, draft.Priority, draft.HumanOnly, draft.Labels).
			QueryRow(func(row pgx.Row) error {
				var err error
				rows[i], err = scanRuntimeTask(row)
				return err
			})
	}
	if err := tx.SendBatch(ctx, &batch).Close(); err != nil {
		return nil, err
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
