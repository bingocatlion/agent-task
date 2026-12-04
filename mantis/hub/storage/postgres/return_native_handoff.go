// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func returnNativeHandoffs(tx pgx.Tx, tenant string) storage.CutoverTable {
	return storage.CutoverTable{
		Name: "return_postgres_handoff_receipts", Relation: "return_postgres_handoff_receipts",
		Columns: []string{"project", "principal", "request_id", "source_tenant", "fingerprint", "body"},
		Open: func(ctx context.Context) (storage.CutoverRows, error) {
			rows, err := tx.Query(ctx, `SELECT project_id,principal_id,request_id,tenant_id,fingerprint,body
				FROM mantis.command_receipts WHERE tenant_id=$1 AND kind='task-handoff' ORDER BY project_id,principal_id,request_id`, tenant)
			if err != nil {
				return nil, cutoverDatabaseError(err)
			}
			return nativeHandoffRows{returnRows{rows}}, nil
		},
	}
}

type nativeHandoffRows struct{ returnRows }

func (r nativeHandoffRows) Values() ([]any, error) {
	var project, principal, request, tenant, fingerprint string
	var body []byte
	if err := r.Scan(&project, &principal, &request, &tenant, &fingerprint, &body); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	var recorded storage.TaskHandoffResult
	if err := json.Unmarshal(body, &recorded); err != nil || !identifier.MatchString(recorded.TaskID) || recorded.Version <= 0 ||
		recorded.SubmissionRevision < 0 || (recorded.Status != "review" && recorded.Status != "blocked" && recorded.Status != "todo") ||
		recorded.Next != nil || recorded.NextLeaseLost {
		return nil, errors.New("a frozen PostgreSQL handoff receipt has invalid decision coordinates")
	}
	return []any{project, principal, request, tenant, fingerprint, body}, nil
}
