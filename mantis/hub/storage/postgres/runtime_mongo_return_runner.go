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

func readMongoReturnRunner(ctx context.Context, tx pgx.Tx, tenant string) (storage.RuntimeArchiveRunner, error) {
	var out storage.RuntimeArchiveRunner
	var err error
	out.Bindings, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT id,project_id,base_url,platform_project,workflow_id,runner_id,enabled,version
		FROM mantis.runner_bindings WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",id COLLATE "C"`, pgx.RowToStructByPos[storage.DispatchBinding])
	if err != nil {
		return out, err
	}
	out.Policies, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,binding_id,binding_version,agent_id,enabled,version
		FROM mantis.runner_auto_policies WHERE tenant_id=$1 ORDER BY project_id COLLATE "C"`, pgx.RowToStructByPos[storage.RuntimeArchiveRunnerPolicy])
	if err != nil {
		return out, err
	}
	out.Dispatches, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT d.project_id,d.request_id,d.task_id,d.attempt,d.lease_generation,d.agent_id,d.credential_digest,
		d.fingerprint,COALESCE(d.dispatch_key,''),d.target,d.execution_input,d.input_digest,d.run_id,d.status,d.release_pending,d.cancel_requested,d.automatic,d.auto_policy_version,
		COALESCE(encode(d.result_evidence_sha256,'hex'),''),r.body,COALESCE(r.fingerprint,''),COALESCE(r.credential_fingerprint,'')
		FROM mantis.runner_dispatches d LEFT JOIN mantis.command_receipts r ON `+returnRunnerTerminalAssociation+`
		AND r.principal_id=`+returnRunnerTerminalPrincipal+` AND r.kind=`+returnRunnerTerminalKind+`
		WHERE d.tenant_id=$1 ORDER BY d.project_id COLLATE "C",d.request_id COLLATE "C"`,
		func(row pgx.CollectableRow) (storage.RuntimeArchiveRunnerDispatch, error) {
			return decodeMongoReturnRunnerDispatch(row, tenant)
		})
	return out, err
}

func decodeMongoReturnRunnerDispatch(row pgx.CollectableRow, tenant string) (storage.RuntimeArchiveRunnerDispatch, error) {
	var out storage.RuntimeArchiveRunnerDispatch
	out.Tenant = tenant
	var target []byte
	var receipt storage.Receipt
	err := row.Scan(&out.Project, &out.RequestID, &out.TaskID, &out.Attempt, &out.LeaseGeneration, &out.AgentID, &out.CredentialDigest,
		&out.Fingerprint, &out.Key, &target, &out.Input, &out.InputDigest, &out.RunID, &out.Status, &out.ReleasePending,
		&out.CancelRequested, &out.Automatic, &out.PolicyVersion, &out.ResultEvidenceSHA256, &receipt.Body, &receipt.Fingerprint, &receipt.CredentialFingerprint)
	if err != nil {
		return out, err
	}
	out.Title, _ = strings.CutPrefix(out.Input, storage.RunnerDispatchInput(out.RunnerDispatchRef, out.TaskID, out.Attempt, ""))
	if err := json.Unmarshal(target, &out.Target); err != nil {
		return out, err
	}
	if receipt.Fingerprint != "" {
		if receipt.Fingerprint != out.ResultEvidenceSHA256 {
			return out, errors.New("terminal Runner receipt disagrees with the PostgreSQL dispatch")
		}
		if _, err := storage.RestoreRunnerTerminalReceipt(out.Dispatch, receipt); err != nil {
			return out, err
		}
		out.TerminalResponse = receipt.Body
	}
	return out, nil
}
