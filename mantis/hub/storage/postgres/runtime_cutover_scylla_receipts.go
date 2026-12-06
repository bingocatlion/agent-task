// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
)

// These source-specific kinds preserve request checks that differ from native PostgreSQL.
const (
	scyllaCreateCommand     = "scylla-create-task"
	scyllaCheckpointCommand = "scylla-save-checkpoint"
)

type scyllaTaskBatchReceipt struct {
	InputDigest string
	Tasks       json.RawMessage
}

// decodeScyllaTaskBatch checks the original body digest independently of the command fingerprint.
func decodeScyllaTaskBatch(in storage.RuntimeTaskBatch, body []byte) ([]storage.RuntimeTask, error) {
	var receipt scyllaTaskBatchReceipt
	if err := json.Unmarshal(body, &receipt); err != nil {
		return nil, err
	}
	digest, err := in.CreationInputDigest()
	if err != nil {
		return nil, err
	}
	if receipt.InputDigest != digest {
		return nil, claimFault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	var tasks []storage.RuntimeTask
	if err := json.Unmarshal(receipt.Tasks, &tasks); err != nil {
		return nil, err
	}
	if len(tasks) != len(in.Drafts) {
		return nil, errors.New("ScyllaDB task receipt count differs from the original batch")
	}
	return tasks, nil
}

// scyllaStageReceipts preserves ciphertext and source request checks in the shared receipt relation.
func scyllaStageReceipts(image storage.RuntimeArchive) ([]storage.CutoverTable, error) {
	var claims, tasks, issuances, knowledge [][]any
	for _, claim := range image.Execution.ClaimReceipts {
		claims = append(claims, scyllaReceiptRow(image.Tenant, claim.CommandKey, claim.Receipt))
	}
	for _, issued := range image.CredentialIssuances {
		issuances = append(issuances, scyllaReceiptRow(image.Tenant, issued.CommandKey, issued.Receipt))
	}
	for _, prior := range image.History.CommandReceipts {
		key, body := prior.CommandKey, prior.Response
		switch key.Kind {
		case "create-task":
			key.Kind = scyllaCreateCommand
			var err error
			body, err = json.Marshal(scyllaTaskBatchReceipt{InputDigest: prior.InputDigest, Tasks: prior.Response})
			if err != nil {
				return nil, err
			}
		case storage.TaskCheckpointCommand:
			key.Kind = scyllaCheckpointCommand
		case "review-task", "task-handoff", storage.TaskHeartbeatCommand, storage.TaskNoteCommand, "release-task", "edit-task",
			"dependency_added", "dependency_removed", "reorder-task":
		default:
			return nil, errors.New("unsupported ScyllaDB command receipt")
		}
		tasks = append(tasks, scyllaReceiptRow(image.Tenant, key, storage.Receipt{Fingerprint: prior.Fingerprint, Body: body}))
	}
	writebacks, err := runtimeStageWritebackReceipts(image.Tenant, "scylla_writeback_receipts", image.Execution.Writebacks)
	if err != nil {
		return nil, err
	}
	for _, prior := range image.KnowledgeReceipts {
		if prior.Kind == storage.MemorySearchRebuildKind {
			if err := storage.ValidateMemorySearchRebuildReceipt(prior.CommandKey, prior.Receipt); err != nil {
				return nil, err
			}
		}
		knowledge = append(knowledge, scyllaReceiptRow(image.Tenant, prior.CommandKey, prior.Receipt))
	}
	tables := []storage.CutoverTable{
		scyllaReceiptTable("scylla_claim_receipts", claims),
		scyllaReceiptTable("scylla_task_receipts", tasks),
		writebacks,
		scyllaReceiptTable("credential_issuance_receipts", issuances),
	}
	if len(image.PresenceReceipts) != 0 {
		table, err := controlStageReceipts(image.Tenant, "identity_presence_receipts", image.PresenceReceipts, storage.ValidateIdentityPresenceReceipt)
		if err != nil {
			return nil, err
		}
		tables = append(tables, table)
	}
	if len(image.PlanControlReceipts) > 0 {
		rows := make([][]any, 0, len(image.PlanControlReceipts))
		for _, prior := range image.PlanControlReceipts {
			if err := storage.ValidatePlanControlReceipt(prior.CommandKey, prior.Receipt); err != nil {
				return nil, err
			}
			rows = append(rows, scyllaReceiptRow(image.Tenant, prior.CommandKey, prior.Receipt))
		}
		tables = append(tables, scyllaReceiptTable("plan_control_receipts", rows))
	}
	if len(image.RecoveryReceipts) != 0 {
		table, err := controlStageReceipts(image.Tenant, "task_recovery_preparation_receipts", image.RecoveryReceipts, storage.ValidateTaskRecoveryPreparationReceipt)
		if err != nil {
			return nil, err
		}
		tables = append(tables, table)
	}
	if len(knowledge) != 0 {
		tables = append(tables, scyllaReceiptTable("scylla_knowledge_receipts", knowledge))
	}
	if len(image.RuleSyncReceipts) != 0 {
		rows := make([][]any, 0, len(image.RuleSyncReceipts))
		for _, prior := range image.RuleSyncReceipts {
			if prior.Kind != "report_rule_sync" {
				return nil, errors.New("unsupported ScyllaDB workspace rule sync receipt")
			}
			rows = append(rows, scyllaReceiptRow(image.Tenant, prior.CommandKey, prior.Receipt))
		}
		tables = append(tables, scyllaReceiptTable("rule_sync_command_receipts", rows))
	}
	if len(image.CredentialLifecycle) != 0 {
		var rows [][]any
		for _, prior := range image.CredentialLifecycle {
			switch prior.Kind {
			case storage.CredentialRotationKind, storage.CredentialRenewalKind:
			case storage.AgentCreationKind:
				if len(prior.Receipt.Body) < 32 || prior.Principal != "@owner" || !identifier.MatchString(prior.Project) ||
					!identifier.MatchString(prior.RequestID) || !storage.ValidSHA256(prior.Receipt.Fingerprint) || prior.Receipt.CredentialFingerprint != "" {
					return nil, errors.New("invalid ScyllaDB Agent creation receipt")
				}
			case storage.CredentialRevocationKind:
				if err := storage.ValidateCredentialRevocationReceipt(prior.Receipt); err != nil {
					return nil, err
				}
			case storage.AgentDeactivationKind:
				if _, err := storage.DecodeAgentDeactivationReceipt(prior.CommandKey, prior.Receipt); err != nil {
					return nil, err
				}
			case storage.ProjectGrantKind:
				if _, err := storage.DecodeProjectGrantReceipt(prior.CommandKey, prior.Receipt); err != nil {
					return nil, err
				}
			default:
				return nil, errors.New("unsupported ScyllaDB credential lifecycle receipt")
			}
			rows = append(rows, scyllaReceiptRow(image.Tenant, prior.CommandKey, prior.Receipt))
		}
		tables = append(tables, scyllaReceiptTable("credential_lifecycle_receipts", rows))
	}
	if len(image.ChecklistReceipts) != 0 {
		table, err := checklistStageReceipts(image.Tenant, image.ChecklistReceipts)
		if err != nil {
			return nil, err
		}
		tables = append(tables, table)
	}
	if len(image.ProvisionReceipts) != 0 {
		table, err := controlStageReceipts(image.Tenant, "provisioning_receipts", image.ProvisionReceipts, storage.ValidateProvisioningReceipt)
		if err != nil {
			return nil, err
		}
		tables = append(tables, table)
	}
	if len(image.RuleEditReceipts) != 0 {
		table, err := controlStageReceipts(image.Tenant, "rule_project_edit_receipts", image.RuleEditReceipts, storage.ValidateRuleProjectEditReceipt)
		if err != nil {
			return nil, err
		}
		tables = append(tables, table)
	}
	if len(image.RunnerReceipts) != 0 {
		table, err := controlStageReceipts(image.Tenant, "runner_settings_receipts", image.RunnerReceipts, storage.ValidateRunnerArchiveReceipt)
		if err != nil {
			return nil, err
		}
		tables = append(tables, table)
	}
	return tables, nil
}

func checklistStageReceipts(tenant string, records []storage.RuntimeArchiveReceipt) (storage.CutoverTable, error) {
	if err := storage.ValidateChecklistImportReceiptSet(records); err != nil {
		return storage.CutoverTable{}, err
	}
	rows := make([][]any, 0, len(records))
	for _, record := range records {
		rows = append(rows, scyllaReceiptRow(tenant, record.CommandKey, record.Receipt))
	}
	return scyllaReceiptTable("checklist_import_receipts", rows), nil
}

func controlStageReceipts(tenant, batch string, records []storage.RuntimeArchiveReceipt, validate func(storage.CommandKey, storage.Receipt) error) (storage.CutoverTable, error) {
	rows := make([][]any, 0, len(records))
	for _, record := range records {
		if err := validate(record.CommandKey, record.Receipt); err != nil {
			return storage.CutoverTable{}, err
		}
		rows = append(rows, scyllaReceiptRow(tenant, record.CommandKey, record.Receipt))
	}
	return scyllaReceiptTable(batch, rows), nil
}

// runtimeStageWritebackReceipts uses the native confirmation key and report encoding.
func runtimeStageWritebackReceipts(tenant, batch string, receipts []storage.RuntimeArchiveWriteback) (storage.CutoverTable, error) {
	rows := make([][]any, 0, len(receipts))
	for _, prior := range receipts {
		body, err := json.Marshal(prior.Record)
		if err != nil {
			return storage.CutoverTable{}, err
		}
		key := prior.Record.Report.ReceiptKey(prior.ConfirmationID)
		rows = append(rows, scyllaReceiptRow(tenant, key, storage.Receipt{Fingerprint: prior.Fingerprint, Body: body}))
	}
	return scyllaReceiptTable(batch, rows), nil
}

// scyllaReceiptTable labels independent staging batches in the same physical relation.
func scyllaReceiptTable(name string, rows [][]any) storage.CutoverTable {
	table := scyllaStageTable(name, "project_id principal_id kind request_id fingerprint credential_fingerprint body", rows)
	table.Relation = "command_receipts"
	return table
}

// scyllaReceiptRow preserves the complete destination replay key, including the original principal.
func scyllaReceiptRow(tenant string, key storage.CommandKey, receipt storage.Receipt) []any {
	return []any{tenant, key.Project, key.Principal, key.Kind, key.RequestID, receipt.Fingerprint,
		receipt.CredentialFingerprint, receipt.Body}
}
