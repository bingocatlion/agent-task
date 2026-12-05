// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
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
	out.Dispatches, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,request_id,task_id,attempt,lease_generation,agent_id,credential_digest,
		fingerprint,COALESCE(dispatch_key,''),target,execution_input,input_digest,run_id,status,release_pending,cancel_requested,automatic,auto_policy_version,
		COALESCE(encode(result_evidence_sha256,'hex'),'')
		FROM mantis.runner_dispatches WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",request_id COLLATE "C"`,
		func(row pgx.CollectableRow) (storage.RuntimeArchiveRunnerDispatch, error) {
			return decodeMongoReturnRunnerDispatch(row, tenant)
		})
	return out, err
}

func decodeMongoReturnRunnerDispatch(row pgx.CollectableRow, tenant string) (storage.RuntimeArchiveRunnerDispatch, error) {
	var out storage.RuntimeArchiveRunnerDispatch
	out.Tenant = tenant
	var target []byte
	err := row.Scan(&out.Project, &out.RequestID, &out.TaskID, &out.Attempt, &out.LeaseGeneration, &out.AgentID, &out.CredentialDigest,
		&out.Fingerprint, &out.Key, &target, &out.Input, &out.InputDigest, &out.RunID, &out.Status, &out.ReleasePending,
		&out.CancelRequested, &out.Automatic, &out.PolicyVersion, &out.ResultEvidenceSHA256)
	if err != nil {
		return out, err
	}
	out.Title, _ = strings.CutPrefix(out.Input, storage.RunnerDispatchInput(out.RunnerDispatchRef, out.TaskID, out.Attempt, ""))
	return out, json.Unmarshal(target, &out.Target)
}
