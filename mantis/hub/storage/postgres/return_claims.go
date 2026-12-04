// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const returnPostgresClaimPredicate = "kind IN ('claim-task','claim-next')"
const returnPostgresHandoffPredicate = "kind IN ('task-handoff','handoff-next')"

func returnClaimReceipts(tx pgx.Tx, tenant string) []storage.CutoverTable {
	tables := returnTables(tx, tenant, []returnProjection{
		{"claim_command_receipts", "project principal kind request_id fingerprint credential_fingerprint body",
			`SELECT project_id,principal_id,kind,request_id,fingerprint,credential_fingerprint,body
			FROM mantis.cutover_claim_receipts WHERE tenant_id=$1 ORDER BY project_id,principal_id,kind,request_id`},
		{"return_postgres_claim_receipts", "project principal kind request_id source_tenant fingerprint credential_fingerprint body",
			`SELECT project_id,principal_id,kind,request_id,tenant_id,fingerprint,credential_fingerprint,body
			FROM mantis.command_receipts WHERE tenant_id=$1 AND ` + returnPostgresClaimPredicate +
				` ORDER BY project_id,principal_id,kind,request_id`},
		{"return_postgres_handoff_next_receipts", "project principal kind request_id source_tenant fingerprint credential_fingerprint body",
			`SELECT CASE WHEN EXISTS (
				SELECT 1 FROM mantis.command_receipts h
				WHERE (h.tenant_id,h.project_id,h.principal_id,h.request_id)=(c.tenant_id,c.project_id,c.principal_id,c.request_id) AND h.kind='task-handoff'
				UNION ALL
				SELECT 1 FROM mantis.cutover_handoff_receipts h
				WHERE (h.tenant_id,h.project_id,h.principal_id,h.request_id)=(c.tenant_id,c.project_id,c.principal_id,c.request_id)
			) THEN c.project_id END,c.principal_id,c.kind,c.request_id,c.tenant_id,c.fingerprint,c.credential_fingerprint,c.body
			FROM mantis.command_receipts c WHERE c.tenant_id=$1 AND c.kind='handoff-next' ORDER BY c.project_id,c.principal_id,c.request_id`},
	})
	tables[0].Relation = "command_receipts"
	tables[2].Relation = "return_postgres_claim_receipts"
	return tables
}
