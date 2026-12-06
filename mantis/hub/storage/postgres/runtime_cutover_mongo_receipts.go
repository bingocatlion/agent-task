// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
)

func mongoStageTaskReceipts(tenant string, records []storage.RuntimeArchiveCommandReceipt,
	claims []storage.RuntimeArchiveClaimReceipt) (mongoStageProjection, error) {
	var items int64
	rows := make([][]any, 0, len(records)+len(claims))
	for _, prior := range records {
		key := prior.CommandKey
		if !identifier.MatchString(key.Project) || !identifier.MatchString(key.Principal) || !identifier.MatchString(key.RequestID) ||
			!storage.ValidSHA256(prior.Fingerprint) || !json.Valid(prior.Response) {
			return mongoStageProjection{}, errors.New("invalid MongoDB task receipt in the PostgreSQL staging projection")
		}
		switch key.Kind {
		case "create-task":
			var body []json.RawMessage
			if err := json.Unmarshal(prior.Response, &body); err != nil || len(body) == 0 || len(body) > storage.MaxTaskBatch {
				return mongoStageProjection{}, errors.New("invalid MongoDB task creation receipt batch")
			}
			items += int64(len(body))
			key.Kind = mongoCreateCommand
		case storage.TaskCheckpointCommand:
			key.Kind = mongoCheckpointCommand
		case storage.PostgresCheckpointReceiptKind:
			key.Kind = storage.TaskCheckpointCommand
		case "edit-task", "reorder-task", "dependency_added", "dependency_removed", "release-task", "review-task", "task-handoff",
			storage.TaskNoteCommand, storage.TaskHeartbeatCommand:
		default:
			return mongoStageProjection{}, errors.New("unsupported MongoDB task receipt in the PostgreSQL staging projection")
		}
		rows = append(rows, scyllaReceiptRow(tenant, key, storage.Receipt{Fingerprint: prior.Fingerprint, Body: prior.Response}))
	}
	for _, claim := range claims {
		if !identifier.MatchString(claim.Project) || !identifier.MatchString(claim.Principal) || !identifier.MatchString(claim.RequestID) ||
			(claim.Kind != "claim-next" && claim.Kind != "claim-task" && claim.Kind != "handoff-next") ||
			!storage.ValidSHA256(claim.Receipt.Fingerprint) || !storage.ValidSHA256(claim.Receipt.CredentialFingerprint) || len(claim.Receipt.Body) == 0 {
			return mongoStageProjection{}, errors.New("invalid MongoDB encrypted claim receipt in the PostgreSQL staging projection")
		}
		rows = append(rows, scyllaReceiptRow(tenant, claim.CommandKey, claim.Receipt))
	}
	return mongoStageProjection{batches: []mongoStageBatch{{scyllaReceiptTable("mongo_task_receipts", rows), int64(len(rows))}},
		oldDeferred: map[string]int64{"command_receipts": int64(len(rows)), "task_receipt_items": items}}, nil
}

func mongoStageCredentialReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	rows := make([][]any, 0, len(image.CredentialIssuances)+len(image.CredentialLifecycle))
	for _, group := range [][]storage.RuntimeArchiveReceipt{image.CredentialIssuances, image.CredentialLifecycle} {
		for _, record := range group {
			key, receipt := record.CommandKey, record.Receipt
			if !identifier.MatchString(key.Project) || key.Principal != "@owner" || !identifier.MatchString(key.RequestID) ||
				!storage.ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" {
				return mongoStageProjection{}, errors.New("invalid MongoDB credential receipt in the PostgreSQL staging projection")
			}
			switch key.Kind {
			case storage.CredentialIssuanceKind, storage.CredentialRotationKind, storage.CredentialRenewalKind, storage.AgentCreationKind:
				if len(receipt.Body) < 32 {
					return mongoStageProjection{}, errors.New("invalid MongoDB credential receipt body")
				}
			case storage.CredentialRevocationKind:
				if err := storage.ValidateCredentialRevocationReceipt(receipt); err != nil {
					return mongoStageProjection{}, err
				}
			case storage.AgentDeactivationKind:
				if _, err := storage.DecodeAgentDeactivationReceipt(key, receipt); err != nil {
					return mongoStageProjection{}, err
				}
			case storage.ProjectGrantKind:
				if _, err := storage.DecodeProjectGrantReceipt(key, receipt); err != nil {
					return mongoStageProjection{}, err
				}
			default:
				return mongoStageProjection{}, errors.New("unsupported MongoDB credential receipt in the PostgreSQL staging projection")
			}
			rows = append(rows, scyllaReceiptRow(image.Tenant, key, receipt))
		}
	}
	return mongoStageProjection{batches: []mongoStageBatch{{scyllaReceiptTable("mongo_credential_receipts", rows), int64(len(rows))}},
		oldDeferred: map[string]int64{"command_receipts": int64(len(rows))}}, nil
}

func mongoStageIdentityPresenceReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	return mongoStageControlReceipts(image.Tenant, "identity_presence_receipts", image.PresenceReceipts, storage.ValidateIdentityPresenceReceipt)
}

func mongoStageWritebackReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	receipts := image.Execution.Writebacks
	table, err := runtimeStageWritebackReceipts(image.Tenant, "mongo_writeback_receipts", receipts)
	if err != nil {
		return mongoStageProjection{}, err
	}
	count := int64(len(receipts))
	return mongoStageProjection{batches: []mongoStageBatch{{table, count}},
		oldDeferred: map[string]int64{"command_receipts": count}}, nil
}

func mongoStageChecklistImportReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	if len(image.ChecklistReceipts) == 0 {
		return mongoStageProjection{}, nil
	}
	table, err := checklistStageReceipts(image.Tenant, image.ChecklistReceipts)
	if err != nil {
		return mongoStageProjection{}, err
	}
	count := int64(len(image.ChecklistReceipts))
	return mongoStageProjection{batches: []mongoStageBatch{{table, count}},
		oldDeferred: map[string]int64{"command_receipts": count}}, nil
}

func mongoStageProvisioningReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	return mongoStageControlReceipts(image.Tenant, "provisioning_receipts", image.ProvisionReceipts, storage.ValidateProvisioningReceipt)
}

func mongoStageRuleProjectEditReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	return mongoStageControlReceipts(image.Tenant, "rule_project_edit_receipts", image.RuleEditReceipts, storage.ValidateRuleProjectEditReceipt)
}

func mongoStageRunnerSettingsReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	return mongoStageControlReceipts(image.Tenant, "runner_settings_receipts", image.RunnerReceipts, storage.ValidateRunnerArchiveReceipt)
}

func mongoStageGraphBuildReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	var rows []storage.RuntimeArchiveReceipt
	for _, receipt := range image.RepositoryReceipts {
		if storage.IsGraphBuildReceipt(receipt.Kind) {
			rows = append(rows, receipt)
		}
	}
	return mongoStageControlReceipts(image.Tenant, "graph_build_receipts", rows, storage.ValidateGraphBuildReceipt)
}

func mongoStagePlanControlReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	return mongoStageControlReceipts(image.Tenant, "plan_control_receipts", image.PlanControlReceipts, storage.ValidatePlanControlReceipt)
}

func mongoStageRecoveryPreparationReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	return mongoStageControlReceipts(image.Tenant, "task_recovery_preparation_receipts", image.RecoveryReceipts, storage.ValidateTaskRecoveryPreparationReceipt)
}

func mongoStageControlReceipts(tenant, batch string, rows []storage.RuntimeArchiveReceipt, validate func(storage.CommandKey, storage.Receipt) error) (mongoStageProjection, error) {
	if len(rows) == 0 {
		return mongoStageProjection{}, nil
	}
	table, err := controlStageReceipts(tenant, batch, rows, validate)
	if err != nil {
		return mongoStageProjection{}, err
	}
	count := int64(len(rows))
	return mongoStageProjection{batches: []mongoStageBatch{{table, count}},
		oldDeferred: map[string]int64{"command_receipts": count}}, nil
}
