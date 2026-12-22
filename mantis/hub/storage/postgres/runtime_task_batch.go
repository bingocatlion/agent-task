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
	return s.createRuntimeTaskBatchOn(ctx, writer, in, nil)
}

func (s *Schema) createRuntimeTaskBatchOn(ctx context.Context, writer transactionStarter, in storage.RuntimeTaskBatch,
	parents []storage.RuntimeTaskParent,
) ([]storage.RuntimeTask, error) {
	fingerprint, single, err := in.CreationReceiptFingerprint()
	if len(parents) != 0 {
		fingerprint, err = hierarchyTaskCreationFingerprint(in.InputSHA256, parents)
		single = false
	}
	if err != nil {
		return nil, err
	}
	authorize := func(tx pgx.Tx) (storage.RuntimeActor, time.Time, error) {
		actor, expires, err := authorizeRuntimeTaskBatch(ctx, tx, in)
		if err == nil && len(parents) != 0 && actor.CredentialPolicy != "" {
			err = claimFault("FORBIDDEN", "Task hierarchy requires project-wide task creation permission.")
		}
		return actor, expires, err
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
		result, err := decodeRuntimeTaskBatchReceipt(prior, in, fingerprint, single, len(parents) != 0)
		return result, true, err
	}

	var out []storage.RuntimeTask
	err = taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, expires, err := authorize(tx)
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
			out, err = decodeRuntimeTaskBatchReceipt(*prior, in, fingerprint, single, len(parents) != 0)
			return err
		}
		if err := requireTaskBatchPlan(ctx, tx, in); err != nil {
			return err
		}
		if err := checkTaskBatchGraph(in.Drafts); err != nil {
			return err
		}
		out, err = insertRuntimeTaskBatch(ctx, tx, in, actor.ID, now, parents)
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
		actor, expires, err := authorize(tx)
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

func decodeRuntimeTaskBatchReceipt(prior taskCommandReceipt, in storage.RuntimeTaskBatch, fingerprint string, single, hierarchy bool) ([]storage.RuntimeTask, error) {
	if hierarchy && prior.origin != taskReceiptNative {
		return nil, claimFault("CONFLICT", "Request ID was already used with different command parameters.")
	}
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

func insertRuntimeTaskBatch(ctx context.Context, tx pgx.Tx, in storage.RuntimeTaskBatch, actor string, now time.Time,
	parents []storage.RuntimeTaskParent,
) ([]storage.RuntimeTask, error) {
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
	if len(parents) != 0 {
		if err := insertRuntimeTaskParents(ctx, tx, in.ProjectKey, rows, ids, parents); err != nil {
			return nil, err
		}
	}
	addedDependencies, err := insertTaskBatchDependencies(ctx, tx, in, ids)
	if err != nil {
		return nil, err
	}
	if err := appendTaskBatchEvents(ctx, tx, in.ProjectKey, rows, actor, now, addedDependencies); err != nil {
		return nil, err
	}
	if addedDependencies {
		if err := loadRuntimeProjectDependencies(ctx, tx, in.ProjectKey, rows); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func insertTaskBatchDependencies(ctx context.Context, tx pgx.Tx, in storage.RuntimeTaskBatch, ids map[string]string) (bool, error) {
	var tasks, prerequisites []string
	for _, draft := range in.Drafts {
		links := slices.Clone(draft.DependsOn)
		for _, ref := range draft.DependsRefs {
			links = append(links, ids[ref])
		}
		slices.Sort(links)
		for _, prerequisite := range slices.Compact(links) {
			tasks = append(tasks, ids[draft.Ref])
			prerequisites = append(prerequisites, prerequisite)
		}
	}
	if len(prerequisites) == 0 {
		return false, nil
	}
	inserted, err := tx.Exec(ctx, `INSERT INTO mantis.task_dependencies(tenant_id,project_id,task_id,prerequisite_id)
		SELECT prior.tenant_id,prior.project_id,link.task_id,prior.id
		FROM unnest($3::text[],$4::text[]) AS link(task_id,prerequisite_id)
		JOIN mantis.tasks prior ON prior.tenant_id=$1 AND prior.project_id=$2 AND prior.id=link.prerequisite_id`,
		in.Tenant, in.Project, tasks, prerequisites)
	if err == nil && inserted.RowsAffected() != int64(len(prerequisites)) {
		return false, claimFault("NOT_FOUND", "A task prerequisite was not found in this project.")
	}
	return err == nil, err
}

// appendTaskBatchEvents allocates a contiguous event range under the project lock.
func appendTaskBatchEvents(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, tasks []storage.RuntimeTask,
	actor string, now time.Time, addedDependencies bool) error {
	if len(tasks) == 0 {
		return nil
	}
	ids := make([]string, len(tasks))
	for i, task := range tasks {
		ids[i] = task.ID
	}
	inserted, err := tx.Exec(ctx, `WITH advanced AS (
		UPDATE mantis.projects SET event_cursor=event_cursor+cardinality($3::text[]),
			dependency_version=dependency_version+CASE WHEN $6::boolean THEN 1 ELSE 0 END
		WHERE tenant_id=$1 AND id=$2 RETURNING event_cursor
	)
	INSERT INTO mantis.project_events(tenant_id,project_id,cursor,task_id,actor,kind,status,created_at)
	SELECT $1,$2,advanced.event_cursor-cardinality($3::text[])+pending.ordinality,pending.task_id,$4,'task_created','todo',$5
	FROM advanced CROSS JOIN unnest($3::text[]) WITH ORDINALITY AS pending(task_id,ordinality)
	ORDER BY pending.ordinality`, key.Tenant, key.Project, ids, actor, now, addedDependencies)
	if err == nil && inserted.RowsAffected() != int64(len(ids)) {
		return errors.New("PostgreSQL did not record all task creation events")
	}
	return err
}
