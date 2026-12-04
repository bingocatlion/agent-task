// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const returnPostgresCommandPredicate = "kind IN ('review-task','create-task')"

func returnPostgresCommandReceipts(tx pgx.Tx, tenant, name, kind string) storage.CutoverTable {
	return storage.CutoverTable{
		Name: name, Relation: "return_postgres_command_receipts",
		Columns: []string{"project", "principal", "kind", "request_id", "source_tenant", "fingerprint", "body"},
		Open: func(ctx context.Context) (storage.CutoverRows, error) {
			rows, err := tx.Query(ctx, `SELECT r.project_id,CASE WHEN o.agent_id IS NOT NULL THEN 'owner' ELSE r.principal_id END,
				r.kind,r.request_id,r.tenant_id,r.fingerprint,r.body
				FROM mantis.command_receipts r LEFT JOIN mantis.runtime_owners o ON (o.tenant_id,o.agent_id)=(r.tenant_id,r.principal_id)
				WHERE r.tenant_id=$1 AND r.kind=$2 ORDER BY 1,2,4`, tenant, kind)
			if err != nil {
				return nil, cutoverDatabaseError(err)
			}
			return returnedPostgresCommandRows{returnRows{rows}}, nil
		},
	}
}

type returnedPostgresCommandRows struct{ returnRows }

func (r returnedPostgresCommandRows) Values() ([]any, error) {
	var project, principal, kind, request, tenant, fingerprint string
	var body []byte
	if err := r.Scan(&project, &principal, &kind, &request, &tenant, &fingerprint, &body); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	if kind == "create-task" {
		if err := validateNativeCreationReceipt(project, body); err != nil {
			return nil, err
		}
	} else if err := validateNativeReviewReceipt(project, body); err != nil {
		return nil, err
	}
	return []any{project, principal, kind, request, tenant, fingerprint, body}, nil
}

func validateNativeReviewReceipt(project string, body []byte) error {
	var review storage.TaskReviewResult
	if err := json.Unmarshal(body, &review); err != nil || !identifier.MatchString(review.TaskID) ||
		(review.Status != "done" && review.Status != "todo") || review.Version <= 0 || review.Revision <= 0 ||
		(review.Task != nil && (review.Task.ID != review.TaskID || review.Task.Project != project ||
			review.Task.Status != review.Status || review.Task.Version != review.Version || review.Task.Revision != review.Revision)) {
		return errors.New("a frozen PostgreSQL review receipt has invalid decision coordinates")
	}
	return nil
}

func validateNativeCreationReceipt(project string, body []byte) error {
	single := bytes.HasPrefix(bytes.TrimSpace(body), []byte("{"))
	tasks, err := storage.DecodeNativeTaskCreationReceipt(body, single)
	if err != nil || len(tasks) == 0 {
		return errors.New("a frozen PostgreSQL creation receipt has no usable tasks")
	}
	for _, task := range tasks {
		if task.Project != project || !identifier.MatchString(task.ID) {
			return errors.New("a frozen PostgreSQL creation receipt has invalid task coordinates")
		}
	}
	return nil
}
