// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const returnTaskDetailPredicate = "kind IN ('edit-task','reorder-task','dependency_added','dependency_removed','release-task','add-task-note','save-checkpoint','heartbeat-task')"

func returnTaskReceipts(tx pgx.Tx, tenant string) []storage.CutoverTable {
	return []storage.CutoverTable{
		returnTaskDetailTable(tx, tenant, "task_detail_command_receipts", `WITH edits AS (
				SELECT project_id,principal_id,kind,request_id,fingerprint,credential_fingerprint,body,true AS native
				FROM mantis.command_receipts WHERE tenant_id=$1 AND `+returnTaskDetailPredicate+`
				UNION ALL
				SELECT project_id,principal_id,kind,request_id,fingerprint,'',convert_to(body::text,'UTF8'),false
				FROM mantis.cutover_task_receipts WHERE tenant_id=$1 AND `+returnTaskDetailPredicate+`
			)
			SELECT e.project_id,CASE WHEN o.agent_id IS NOT NULL THEN 'owner' ELSE e.principal_id END,
				e.kind,e.request_id,e.fingerprint,e.credential_fingerprint,e.body,e.native
			FROM edits e LEFT JOIN mantis.runtime_owners o ON (o.tenant_id,o.agent_id)=($1,e.principal_id)
			ORDER BY 1,2,3,4,e.native`),
		returnTaskDetailTable(tx, tenant, "review_command_receipts", `
			SELECT project_id,principal_id,'review-task',request_id,fingerprint,'',convert_to(body::text,'UTF8'),false
			FROM mantis.cutover_review_receipts WHERE tenant_id=$1 ORDER BY project_id,principal_id,request_id`),
		returnTaskDetailTable(tx, tenant, "task_creation_command_receipts", `
			SELECT project_id,principal_id,kind,request_id,fingerprint,'',convert_to(body::text,'UTF8'),false
			FROM mantis.cutover_task_receipts WHERE tenant_id=$1 AND kind='create-tasks' ORDER BY project_id,principal_id,request_id`),
	}
}

func returnTaskDetailTable(tx pgx.Tx, tenant, name, query string) storage.CutoverTable {
	return storage.CutoverTable{
		Name: name, Relation: "command_receipts",
		Columns: strings.Fields("project principal kind request_id fingerprint credential_fingerprint body"),
		Open: func(ctx context.Context) (storage.CutoverRows, error) {
			rows, err := tx.Query(ctx, query, tenant)
			if err != nil {
				return nil, cutoverDatabaseError(err)
			}
			return returnTaskDetailRows{returnRows{rows}}, nil
		},
	}
}

type returnTaskDetailRows struct{ returnRows }

func (r returnTaskDetailRows) Values() ([]any, error) {
	var project, principal, kind, request, fingerprint, credential string
	var body []byte
	var native bool
	if err := r.Scan(&project, &principal, &kind, &request, &fingerprint, &credential, &body, &native); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	if kind == "create-tasks" {
		if err := validateReturnedTaskCreation(project, body); err != nil {
			return nil, err
		}
		return []any{project, principal, kind, request, fingerprint, credential, body}, nil
	}
	var task storage.RuntimeTask
	if err := json.Unmarshal(body, &task); err != nil || task.Project != project || !identifier.MatchString(task.ID) {
		return nil, errors.New("a frozen task command receipt has invalid task coordinates")
	}
	var payload any = body
	if native {
		payload = task
	}
	return []any{project, principal, kind, request, fingerprint, credential, payload}, nil
}

func validateReturnedTaskCreation(project string, body []byte) error {
	var receipt cutoverTaskBatchReceipt
	if err := json.Unmarshal(body, &receipt); err != nil || len(receipt.Tasks) == 0 {
		return errors.New("a frozen task creation receipt has no usable batch")
	}
	for _, item := range receipt.Tasks {
		var task storage.RuntimeTask
		if err := json.Unmarshal(item.Task, &task); err != nil || task.Project != project ||
			!identifier.MatchString(task.ID) || !identifier.MatchString(item.Ref) {
			return errors.New("a frozen task creation receipt has invalid task coordinates")
		}
	}
	return nil
}
