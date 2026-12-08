// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
)

func runtimeStageRunner(image storage.RuntimeArchive) ([]storage.CutoverTable, error) {
	if len(image.Runner.Bindings)+len(image.Runner.Policies)+len(image.Runner.Dispatches) == 0 {
		return nil, nil
	}
	var bindings, policies, dispatches, receipts [][]any
	var hasResultEvidence bool
	for _, row := range image.Runner.Bindings {
		bindings = append(bindings, []any{image.Tenant, row.Project, row.ID, row.BaseURL, row.PlatformProject,
			row.WorkflowID, row.RunnerID, row.Enabled, row.Version})
	}
	for _, row := range image.Runner.Policies {
		policies = append(policies, []any{image.Tenant, row.Project, row.BindingID, row.BindingVersion,
			row.AgentID, row.Enabled, row.Version})
	}
	for _, row := range image.Runner.Dispatches {
		if row.Tenant != image.Tenant || row.Target == nil || !row.Terminal() || row.ReleasePending || row.LeaseGeneration < 1 {
			return nil, errors.New("Runner transfer requires a verified settled dispatch")
		}
		target, err := json.Marshal(row.Target)
		if err != nil {
			return nil, err
		}
		var digest []byte
		if row.ResultEvidenceSHA256 != "" {
			digest, err = hex.DecodeString(row.ResultEvidenceSHA256)
			if err != nil || len(digest) != sha256.Size {
				return nil, errors.New("Runner transfer requires a valid terminal evidence digest")
			}
			hasResultEvidence = true
		}
		if len(row.TerminalResponse) != 0 {
			receipt := storage.Receipt{Fingerprint: row.ResultEvidenceSHA256, Body: row.TerminalResponse}
			if _, err := storage.RestoreRunnerTerminalReceipt(row.Dispatch, receipt); err != nil {
				return nil, err
			}
			receipts = append(receipts, scyllaReceiptRow(image.Tenant, storage.RunnerTerminalReceiptKey(row.Project, row.RequestID), receipt))
		}
		dispatches = append(dispatches, []any{image.Tenant, row.Project, row.RequestID, row.TaskID, row.Attempt, row.LeaseGeneration,
			row.AgentID, row.CredentialDigest, row.Fingerprint, row.Key, target, row.Input, row.InputDigest, row.RunID, row.Status,
			row.CancelRequested, row.Automatic, row.PolicyVersion, digest})
	}
	columns := "project_id request_id task_id attempt lease_generation agent_id credential_digest fingerprint dispatch_key target execution_input input_digest run_id status cancel_requested automatic auto_policy_version"
	// Keep the original signed projection for archives without result digests.
	if hasResultEvidence {
		columns += " result_evidence_sha256"
	} else {
		for i := range dispatches {
			dispatches[i] = dispatches[i][:len(dispatches[i])-1]
		}
	}
	tables := []storage.CutoverTable{
		scyllaStageTable("runner_bindings", "project_id id base_url platform_project workflow_id runner_id enabled version", bindings),
		scyllaStageTable("runner_auto_policies", "project_id binding_id binding_version agent_id enabled version", policies),
		scyllaStageTable("runner_dispatches", columns, dispatches),
	}
	if len(receipts) != 0 {
		tables = append(tables, scyllaReceiptTable("runner_terminal_receipts", receipts))
	}
	return tables, nil
}
