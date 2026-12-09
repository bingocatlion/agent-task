// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func (rows *mongoArchiveRows) visitCommandReceipt(collection string, raw bson.Raw) error {
	if collection == receiptItemCollection {
		kind, _ := raw.Lookup("_id", "receipt", "kind").StringValueOK()
		if kind != "create-task" {
			rows.unmapped[collection]++
			return nil
		}
		var item receiptItem
		if err := bson.Unmarshal(raw, &item); err != nil {
			return err
		}
		if len(rows.receiptItems[item.ID.Receipt]) >= storage.MaxTaskBatch {
			return errors.New("MongoDB archive task receipt contains too many response items")
		}
		rows.receiptItems[item.ID.Receipt] = append(rows.receiptItems[item.ID.Receipt], item)
		return nil
	}

	kind, _ := raw.Lookup("_id", "kind").StringValueOK()
	if storage.IsChecklistImportReceiptKind(kind) {
		return collectArchiveRow(raw, rows.checklistReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	}
	if storage.IsRuleProjectEditReceipt(kind) {
		return collectArchiveRow(raw, rows.ruleEditReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	}
	if storage.IsRuleCatalogReceipt(kind) {
		return collectArchiveRow(raw, rows.ruleCatalogReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	}
	switch kind {
	case storage.IdentityPresenceReceiptKind:
		return collectArchiveRow(raw, rows.presenceReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case storage.TaskRecoveryPreparationKind:
		return collectArchiveRow(raw, rows.recoveryReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case storage.PlanStageStartKind, storage.PlanConflictReviewKind, storage.PlanInlinePreviewKind:
		return collectArchiveRow(raw, rows.planControlReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case storage.RunnerBindingWriteKind, storage.RunnerAutoPolicyWriteKind, storage.RunnerSettledControlKind, storage.RunnerEmptyReservationKind:
		return collectArchiveRow(raw, rows.runnerReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case storage.LegacyRulePublishKind:
		return collectArchiveRow(raw, rows.legacyRuleReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case storage.ProjectCreationKind, storage.EnrollmentIssuanceKind:
		return collectArchiveRow(raw, rows.provisionReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case storage.DocumentWriteKind:
		return collectArchiveRow(raw, rows.documentReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case storage.MemoryWriteKind, memoryDeleteKind, storage.MemorySearchRebuildKind:
		return collectArchiveRow(raw, rows.memoryReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case memoryFileSyncKind, memoryFileResolveKind, storage.MemoryFilePinKind, storage.MemoryFileRetentionKind:
		return collectArchiveRow(raw, rows.memoryFileReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case storage.KnowledgeRetentionKind:
		return collectArchiveRow(raw, rows.retentionReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case ruleSyncCommand:
		return collectArchiveRow(raw, rows.ruleSyncReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case storage.BranchInventoryKind, storage.RefPolicyKind, storage.RepositoryLinkKind:
		return collectArchiveRow(raw, rows.repositoryReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case storage.GraphPublicationKind, storage.GraphPrepareKind, storage.GraphFailureKind:
		return collectArchiveRow(raw, rows.graphArchive.receipts, func(row taskResultReceipt) receiptID { return row.ID })
	case storage.CredentialIssuanceKind, storage.CredentialRotationKind, storage.CredentialRenewalKind,
		storage.CredentialRevocationKind, storage.ProjectGrantKind, storage.AgentCreationKind, storage.AgentDeactivationKind:
		return collectArchiveRow(raw, rows.credentialReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case storage.RegistrationSubmissionKind, storage.RegistrationDecisionKind, storage.RegistrationClaimKind, storage.DirectEnrollmentKind:
		return collectArchiveRow(raw, rows.registrationReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	case "create-task", "edit-task", "reorder-task", "dependency_added", "dependency_removed", releaseTaskCommand,
		storage.TaskNoteCommand, storage.TaskCheckpointCommand, storage.PostgresCheckpointReceiptKind, storage.TaskHeartbeatCommand, reviewKind, handoffKind,
		"claim-next", "claim-task", handoffNextKind:
		return collectArchiveRow(raw, rows.commandReceipts, func(row taskResultReceipt) receiptID { return row.ID })
	default:
		if strings.HasPrefix(kind, "writeback:") {
			return collectArchiveRow(raw, rows.writebackReceipts, func(row taskResultReceipt) receiptID { return row.ID })
		}
		rows.unmapped[collection]++
		return nil
	}
}

func (rows *mongoArchiveRows) projectLegacyRuleReceipts(ctx context.Context, rules []storage.Rule) ([]storage.RuntimeArchiveRuleCatalogReceipt, error) {
	var out []storage.RuntimeArchiveRuleCatalogReceipt
	for _, id := range slices.SortedFunc(maps.Keys(rows.legacyRuleReceipts), compareArchiveReceiptIDs) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		row := rows.legacyRuleReceipts[id]
		if row.Count != 1 {
			return nil, errors.New("invalid MongoDB legacy rule publication receipt")
		}
		out = append(out, storage.RuntimeArchiveRuleCatalogReceipt{RuleCatalogReceiptKey: storage.RuleCatalogReceiptKey{
			RuleSet: id.Scope.Project, Principal: id.Principal, Kind: id.Kind, RequestID: id.Request},
			Receipt: storage.Receipt{Fingerprint: row.Fingerprint, CredentialFingerprint: row.CredentialFingerprint, Body: row.Body}})
	}
	return out, storage.ValidateLegacyRuleReceipts(rules, out)
}

func (rows *mongoArchiveRows) projectCommandReceipts(ctx context.Context) ([]storage.RuntimeArchiveCommandReceipt, []storage.RuntimeArchiveClaimReceipt, error) {
	keys := slices.SortedFunc(maps.Keys(rows.commandReceipts), compareArchiveReceiptIDs)
	out := make([]storage.RuntimeArchiveCommandReceipt, 0, len(keys))
	var claims []storage.RuntimeArchiveClaimReceipt
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		prior := rows.commandReceipts[key]
		_, projectKnown := rows.projects[key.Scope]
		_, principalKnown := rows.agents[agentID{Tenant: rows.tenant, Actor: key.Principal}]
		if !projectKnown || !principalKnown || !identifier.MatchString(key.Request) || !storage.ValidSHA256(prior.Fingerprint) {
			return nil, nil, errors.New("MongoDB archive task receipt has invalid project, principal or fingerprint")
		}
		command := storage.CommandKey{Project: key.Scope.Project, Principal: key.Principal, Kind: key.Kind, RequestID: key.Request}
		if key.Kind == "claim-next" || key.Kind == "claim-task" || key.Kind == handoffNextKind {
			sealed, err := rows.archiveClaimReceipt(command, prior)
			if err != nil {
				return nil, nil, err
			}
			claims = append(claims, sealed)
			continue
		}
		if prior.CredentialFingerprint != "" {
			return nil, nil, errors.New("MongoDB archive task result receipt has unexpected credential binding")
		}
		var body []byte
		var err error
		if key.Kind == "create-task" {
			body, err = archiveTaskCreationReceipt(prior, rows.receiptItems[key])
			delete(rows.receiptItems, key)
		} else {
			body, err = archiveTaskResultReceipt(prior)
		}
		if err != nil {
			return nil, nil, err
		}
		out = append(out, storage.RuntimeArchiveCommandReceipt{CommandKey: command, Fingerprint: prior.Fingerprint, Response: body})
	}
	if len(rows.receiptItems) != 0 {
		return nil, nil, errors.New("MongoDB archive has response items without a creation receipt")
	}
	return out, claims, nil
}

func compareArchiveReceiptIDs(a, b receiptID) int {
	return cmp.Or(cmp.Compare(a.Scope.Project, b.Scope.Project), cmp.Compare(a.Principal, b.Principal),
		cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Request, b.Request))
}

func (rows *mongoArchiveRows) archiveClaimReceipt(command storage.CommandKey, prior taskResultReceipt) (storage.RuntimeArchiveClaimReceipt, error) {
	credential, known := rows.credentials[credentialID{Tenant: rows.tenant, Digest: prior.CredentialFingerprint}]
	if !archiveDigest(prior.CredentialFingerprint) || !known || credential.OwnerKey || credential.Token.Authority.Actor != command.Principal ||
		credential.Token.Authority.Project != command.Project || prior.Count < 0 || prior.Count > 1 || len(prior.Body) == 0 {
		return storage.RuntimeArchiveClaimReceipt{}, errors.New("MongoDB archive claim receipt has invalid sealed response or credential binding")
	}
	return storage.RuntimeArchiveClaimReceipt{CommandKey: command, Receipt: storage.Receipt{Fingerprint: prior.Fingerprint,
		CredentialFingerprint: prior.CredentialFingerprint, Body: prior.Body}}, nil
}

func archiveTaskCreationReceipt(prior taskResultReceipt, items []receiptItem) ([]byte, error) {
	if len(prior.Body) != 0 || prior.Count < 1 || len(items) != prior.Count {
		return nil, errors.New("MongoDB archive task creation receipt count does not match its response items")
	}
	slices.SortFunc(items, func(a, b receiptItem) int { return cmp.Compare(a.ID.Ordinal, b.ID.Ordinal) })
	results := make([]storage.RuntimeTask, len(items))
	seen := make(map[string]bool, len(items))
	for i, item := range items {
		if item.ID.Ordinal != i || !archiveReceiptTask(prior.ID, item.Value) || seen[item.Value.ID] {
			return nil, errors.New("MongoDB archive task creation receipt has duplicate or invalid response items")
		}
		seen[item.Value.ID] = true
		results[i] = item.Value
	}
	return json.Marshal(results)
}

func archiveTaskResultReceipt(prior taskResultReceipt) ([]byte, error) {
	if prior.Count != 1 || len(prior.Body) == 0 {
		return nil, errors.New("MongoDB archive task receipt has no original response")
	}
	if prior.ID.Kind == reviewKind {
		var result storage.TaskReviewResult
		if err := json.Unmarshal(prior.Body, &result); err != nil || result.Task == nil || !archiveReceiptTask(prior.ID, *result.Task) ||
			result.TaskID != result.Task.ID || result.Revision < 1 || result.Revision != result.Task.Revision ||
			result.Version != result.Task.Version || result.Status != result.Task.Status {
			return nil, errors.New("MongoDB archive review receipt has an invalid original response")
		}
		return prior.Body, nil
	}
	if prior.ID.Kind == handoffKind {
		var result storage.TaskHandoffResult
		if err := json.Unmarshal(prior.Body, &result); err != nil || !identifier.MatchString(result.TaskID) || result.Version < 1 ||
			(result.Status != "todo" && result.Status != "blocked" && result.Status != "review") || result.Next != nil || result.NextLeaseLost {
			return nil, errors.New("MongoDB archive handoff receipt has an invalid original response")
		}
		return prior.Body, nil
	}
	var result storage.RuntimeTask
	if err := json.Unmarshal(prior.Body, &result); err != nil || !archiveReceiptTask(prior.ID, result) ||
		((prior.ID.Kind == storage.TaskCheckpointCommand || prior.ID.Kind == storage.PostgresCheckpointReceiptKind) && result.Checkpoint == nil) {
		return nil, errors.New("MongoDB archive task receipt has an invalid original response")
	}
	return prior.Body, nil
}

func archiveReceiptTask(key receiptID, task storage.RuntimeTask) bool {
	return task.Project == key.Scope.Project && identifier.MatchString(task.ID) && task.Version > 0
}
