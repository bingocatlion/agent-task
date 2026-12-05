// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const returnRunnerTerminalKind = "'" + storage.RunnerTerminalReceiptKind + "'"
const returnRunnerTerminalPrincipal = "'" + storage.RunnerTerminalReceiptPrincipal + "'"
const returnRunnerTerminalPredicate = "kind=" + returnRunnerTerminalKind
const returnRunnerTerminalAssociation = "(d.tenant_id,d.project_id,d.request_id)=(r.tenant_id,r.project_id,r.request_id)"

var returnRunnerProjections = []returnProjection{
	{"dispatch_bindings", "project id base_url platform_project workflow_id runner_id enabled version",
		`SELECT project_id,id,base_url,platform_project,workflow_id,runner_id,enabled,version
		FROM mantis.runner_bindings WHERE tenant_id=$1 ORDER BY project_id,id`},
	{"auto_dispatch_policies", "project binding_id binding_version agent_id enabled version",
		`SELECT project_id,binding_id,binding_version,agent_id,enabled,version
		FROM mantis.runner_auto_policies WHERE tenant_id=$1 ORDER BY project_id`},
	{"dispatches", "project request_id fingerprint task_id attempt agent_id status run_id dispatch_key target_snapshot execution_input input_digest cancel_requested release_pending automatic credential_hash return_postgres_tenant return_lease_generation return_auto_policy_version",
		`SELECT project_id,request_id,fingerprint,task_id,attempt,agent_id,status,run_id,COALESCE(dispatch_key,''),
		CASE WHEN target='null'::jsonb THEN '' ELSE target::text END,execution_input,input_digest,cancel_requested,release_pending,automatic,
		NULLIF(credential_digest,''),CASE WHEN sqlite_cutover THEN '' ELSE tenant_id END,lease_generation,auto_policy_version
		FROM mantis.runner_dispatches WHERE tenant_id=$1 ORDER BY project_id,request_id`},
}

func returnRunnerTerminalReceipts(ctx context.Context, tx pgx.Tx, tenant string) (storage.CutoverTable, bool, error) {
	rows, err := tx.Query(ctx, `SELECT r.principal_id,r.fingerprint,r.credential_fingerprint,r.body,
		COALESCE(d.task_id,''),COALESCE(d.attempt,0),COALESCE(d.dispatch_key,''),COALESCE(d.run_id,''),COALESCE(d.status,''),
		COALESCE(encode(d.result_evidence_sha256,'hex'),'')
		FROM mantis.command_receipts r LEFT JOIN mantis.runner_dispatches d ON `+returnRunnerTerminalAssociation+
		` WHERE r.tenant_id=$1 AND r.kind=`+returnRunnerTerminalKind, tenant)
	if err != nil {
		return storage.CutoverTable{}, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var principal, digest string
		var receipt storage.Receipt
		var d storage.Dispatch
		if err := rows.Scan(&principal, &receipt.Fingerprint, &receipt.CredentialFingerprint, &receipt.Body,
			&d.TaskID, &d.Attempt, &d.Key, &d.RunID, &d.Status, &digest); err != nil {
			return storage.CutoverTable{}, false, err
		}
		if principal != storage.RunnerTerminalReceiptPrincipal || digest != receipt.Fingerprint {
			return storage.CutoverTable{}, false, errors.New("Runner terminal receipt disagrees with the PostgreSQL dispatch")
		}
		if _, err := storage.RestoreRunnerTerminalReceipt(d, receipt); err != nil {
			return storage.CutoverTable{}, false, err
		}
	}
	if err := rows.Err(); err != nil {
		return storage.CutoverTable{}, false, err
	}
	var hasEvidence bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.runner_dispatches
		WHERE tenant_id=$1 AND result_evidence_sha256 IS NOT NULL)`, tenant).Scan(&hasEvidence); err != nil || !hasEvidence {
		return storage.CutoverTable{}, false, err
	}
	table := returnTables(tx, tenant, []returnProjection{
		{"runner_terminal_receipts", "project principal kind request_id fingerprint credential_fingerprint body",
			`SELECT d.project_id,` + returnRunnerTerminalPrincipal + `,` + returnRunnerTerminalKind + `,d.request_id,
			encode(d.result_evidence_sha256,'hex'),'',COALESCE(r.body,convert_to('null','UTF8'))
			FROM mantis.runner_dispatches d LEFT JOIN mantis.command_receipts r ON ` + returnRunnerTerminalAssociation +
				` AND r.principal_id=` + returnRunnerTerminalPrincipal + ` AND r.kind=` + returnRunnerTerminalKind +
				` WHERE d.tenant_id=$1 AND d.result_evidence_sha256 IS NOT NULL ORDER BY d.project_id,d.request_id`},
	})[0]
	table.Relation = "command_receipts"
	return table, true, nil
}
