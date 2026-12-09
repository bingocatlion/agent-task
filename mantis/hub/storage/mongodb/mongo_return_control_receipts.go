// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

var mongoReturnCredentialReceiptNames = map[string]string{
	storage.CredentialIssuanceKind:   "credential_issuance_receipts",
	storage.CredentialRotationKind:   "credential_rotation_receipts",
	storage.CredentialRenewalKind:    "credential_renewal_receipts",
	storage.CredentialRevocationKind: "credential_revocation_receipts",
	storage.ProjectGrantKind:         "project_grant_receipts",
	storage.AgentCreationKind:        "agent_creation_receipts",
	storage.AgentDeactivationKind:    "agent_deactivation_receipts",
}

// StagePostgresReturnControlReceipts preserves control command idempotency behind the target fence.
func (s *Store) StagePostgresReturnControlReceipts(ctx context.Context, targetID string, source storage.MongoReturnControlReceipts) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	frozen := source.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: source.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, wanted, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnControlReceipts(ctx, wanted, source)
	})
}

func (s *Store) stageMongoReturnControlReceipts(ctx context.Context, wanted storage.MongoReturnReservation,
	source storage.MongoReturnControlReceipts) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.Runner == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return Runner history before staging credential and writeback receipts.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	receipt, err := s.projectMongoReturnControlReceipts(ctx, wanted.Tenant, gate.Runner.Deferred, source.Receipts)
	if err != nil {
		return empty, err
	}
	write := gate.ControlReceipts == nil
	if write {
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
	} else if !maps.Equal(gate.ControlReceipts.Copied, receipt.Copied) || !maps.Equal(gate.ControlReceipts.Deferred, receipt.Deferred) {
		return empty, fault("TARGET_MISMATCH", "The MongoDB return credential and writeback receipt totals differ from the source.")
	}
	for _, item := range source.Receipts {
		id := returnControlReceiptID(wanted.Tenant, item.CommandKey)
		if err := s.storeMongoReturnResultReceipt(ctx, id, item.Receipt, write); err != nil {
			return empty, err
		}
	}
	filter := bson.D{{Key: "$or", Value: bson.A{
		bson.D{{Key: "_id.kind", Value: bson.D{{Key: "$in", Value: bson.A{
			storage.CredentialIssuanceKind, storage.CredentialRotationKind, storage.CredentialRenewalKind,
			storage.CredentialRevocationKind, storage.ProjectGrantKind, storage.AgentCreationKind, storage.ChecklistImportKind,
			storage.ProjectCreationKind, storage.EnrollmentIssuanceKind,
			storage.AgentDeactivationKind, storage.IdentityPresenceReceiptKind,
			storage.RuleBindingWriteKind, storage.RuleVariablesWriteKind, storage.RuleGrantWriteKind, storage.RuleOverrideWriteKind, storage.LegacyRuleBindingKind,
			storage.RunnerBindingWriteKind, storage.RunnerAutoPolicyWriteKind, storage.RunnerSettledControlKind, storage.RunnerEmptyReservationKind, storage.GraphPrepareKind, storage.GraphFailureKind, storage.PlanStageStartKind, storage.PlanConflictReviewKind, storage.PlanInlinePreviewKind, storage.TaskRecoveryPreparationKind,
		}}}}},
		bson.D{{Key: "_id.kind", Value: bson.Regex{Pattern: "^writeback:"}}},
		bson.D{{Key: "_id.kind", Value: bson.Regex{Pattern: "^" + storage.ChecklistImportPartPrefix}}},
	}}}
	if err := s.checkMongoReturnRowCount(ctx, receiptCollection, filter, int64(len(source.Receipts))); err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	if !write {
		return result, nil
	}
	return result, s.writeMongoReturnRows(ctx, gate, "control_receipts", nil, nil, receipt)
}

func returnControlReceiptID(tenant string, key storage.CommandKey) receiptID {
	return projectCommandReceiptID(projectID{Tenant: tenant, Project: key.Project}, key)
}

func (s *Store) projectMongoReturnControlReceipts(ctx context.Context, tenant string, previous map[string]int64,
	receipts []storage.RuntimeArchiveReceipt) (mongoReturnDataReceipt, error) {
	rows := mongoArchiveRows{tenant: tenant, projects: make(map[projectID]archivedMongoProject), agents: make(map[agentID]archivedMongoAgent),
		grants: make(map[grantID]managedGrant),
		plans:  make(map[planID]planDocument), tasks: make(map[taskID]taskDocument),
		credentialReceipts: make(map[receiptID]taskResultReceipt), writebackReceipts: make(map[receiptID]taskResultReceipt)}
	counts := make(map[string]int64)
	var checklistReceipts []storage.RuntimeArchiveReceipt
	for _, item := range receipts {
		id := returnControlReceiptID(tenant, item.CommandKey)
		record := taskResultReceipt{ID: id, Fingerprint: item.Receipt.Fingerprint, Count: 1,
			CredentialFingerprint: item.Receipt.CredentialFingerprint, Body: item.Receipt.Body}
		if name, known := mongoReturnCredentialReceiptNames[id.Kind]; known {
			if err := s.projectMongoReturnCredentialReceipt(ctx, &rows, record); err != nil {
				return mongoReturnDataReceipt{}, err
			}
			counts[name]++
		} else if storage.IsChecklistImportReceiptKind(id.Kind) || storage.IsProvisioningReceiptKind(id.Kind) || storage.IsRuleProjectEditReceipt(id.Kind) || storage.IsRunnerArchiveReceipt(id.Kind) || storage.IsGraphBuildReceipt(id.Kind) || storage.IsPlanControlReceipt(id.Kind) || id.Kind == storage.TaskRecoveryPreparationKind || id.Kind == storage.IdentityPresenceReceiptKind {
			if _, found := rows.projects[id.Scope]; !found {
				var project archivedMongoProject
				if err := s.findMongoReturnReceiptReference(ctx, projectCollection, id.Scope, &project); err != nil {
					return mongoReturnDataReceipt{}, err
				}
				rows.projects[id.Scope] = project
			}
			switch {
			case storage.IsProvisioningReceiptKind(id.Kind):
				if err := storage.ValidateProvisioningReceipt(item.CommandKey, item.Receipt); err != nil {
					return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL provisioning receipt is inconsistent: "+err.Error())
				}
				counts["provisioning_receipts"]++
			case id.Kind == storage.TaskRecoveryPreparationKind:
				if err := storage.ValidateTaskRecoveryPreparationReceipt(item.CommandKey, item.Receipt); err != nil {
					return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL recovery preparation receipt is inconsistent.")
				}
				key := agentID{Tenant: tenant, Actor: id.Principal}
				if _, found := rows.agents[key]; !found {
					var agent archivedMongoAgent
					if err := s.findMongoReturnReceiptReference(ctx, agentCollection, key, &agent); err != nil {
						return mongoReturnDataReceipt{}, err
					}
					rows.agents[key] = agent
				}
				counts["task_recovery_preparation_receipts"]++
			case storage.IsPlanControlReceipt(id.Kind):
				ack, err := storage.DecodePlanControlReceipt(item.CommandKey, item.Receipt)
				if err != nil {
					return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL OpenSpec control receipt is inconsistent: "+err.Error())
				}
				ref := planResourceID{Plan: planID{Scope: id.Scope, Change: ack.Change}, Reference: ack.ID}
				switch item.Kind {
				case storage.PlanStageStartKind:
					var staged planStageDocument
					err = s.findMongoReturnReceiptReference(ctx, planStageCollection, ref, &staged)
				case storage.PlanInlinePreviewKind:
					var preview planPreviewDocument
					err = s.findMongoReturnReceiptReference(ctx, planPreviewCollection, ref, &preview)
					if err == nil && preview.Digest != item.Receipt.Fingerprint {
						err = fault("SOURCE_MISMATCH", "The PostgreSQL OpenSpec request receipt does not match its original preview.")
					}
				case storage.PlanConflictReviewKind:
					var conflict planConflictDocument
					err = s.findMongoReturnReceiptReference(ctx, planConflictCollection, ref, &conflict)
				}
				if err != nil {
					return mongoReturnDataReceipt{}, err
				}
				counts["plan_control_receipts"]++
			case id.Kind == storage.IdentityPresenceReceiptKind:
				if err := storage.ValidateIdentityPresenceReceipt(item.CommandKey, item.Receipt); err != nil {
					return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL presence receipt is inconsistent.")
				}
				var agent archivedMongoAgent
				if err := s.findMongoReturnReceiptReference(ctx, agentCollection, agentID{Tenant: tenant, Actor: id.Principal}, &agent); err != nil {
					return mongoReturnDataReceipt{}, err
				}
				counts["identity_presence_receipts"]++
			case storage.IsGraphBuildReceipt(id.Kind):
				build, err := storage.DecodeGraphBuildReceipt(item.CommandKey, item.Receipt)
				if err != nil {
					return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL graph build receipt is inconsistent: "+err.Error())
				}
				repo := repositoryID{Scope: id.Scope, Repo: build.RepositoryID}
				current, err := s.readGraphBuild(ctx, graphBuildID{Repository: repo, Build: build.ID})
				if errors.Is(err, mongo.ErrNoDocuments) || (err == nil && !current.runtimeBuild().SameBuildCoordinates(build)) {
					return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL graph build receipt does not match its original build.")
				}
				if err != nil {
					return mongoReturnDataReceipt{}, err
				}
				counts["graph_build_receipts"]++
			case storage.IsRunnerArchiveReceipt(id.Kind):
				if err := storage.ValidateRunnerArchiveReceipt(item.CommandKey, item.Receipt); err != nil {
					return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL Runner settings receipt is inconsistent: "+err.Error())
				}
				counts["runner_settings_receipts"]++
			case storage.IsRuleProjectEditReceipt(id.Kind):
				if err := storage.ValidateRuleProjectEditReceipt(item.CommandKey, item.Receipt); err != nil {
					return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL rule edit receipt is inconsistent: "+err.Error())
				}
				if id.Principal != "@owner" {
					key := agentID{Tenant: tenant, Actor: id.Principal}
					if _, found := rows.agents[key]; !found {
						var agent archivedMongoAgent
						if err := s.findMongoReturnReceiptReference(ctx, agentCollection, key, &agent); err != nil {
							return mongoReturnDataReceipt{}, err
						}
						rows.agents[key] = agent
					}
				}
				counts["rule_project_edit_receipts"]++
			default:
				checklistReceipts = append(checklistReceipts, item)
				counts["checklist_import_receipts"]++
			}
		} else if strings.HasPrefix(id.Kind, "writeback:") {
			if err := s.projectMongoReturnWritebackReceipt(ctx, &rows, record); err != nil {
				return mongoReturnDataReceipt{}, err
			}
			counts["writeback_receipts"]++
		} else {
			return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "An unsupported command was included in the PostgreSQL return receipt group.")
		}
	}
	if err := storage.ValidateChecklistImportReceiptSet(checklistReceipts); err != nil {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL checklist import receipts are inconsistent: "+err.Error())
	}
	if _, err := rows.projectCredentialReceipts(ctx); err != nil {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL credential receipts are inconsistent: "+err.Error())
	}
	if _, err := rows.projectWritebackReceipts(ctx); err != nil {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL writeback receipts are inconsistent: "+err.Error())
	}
	deferred := maps.Clone(previous)
	remaining := previous["command_receipts"] - int64(len(receipts))
	if remaining < 0 {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL credential and writeback receipt count exceeds the remaining source receipts.")
	}
	if remaining == 0 {
		delete(deferred, "command_receipts")
	} else {
		deferred["command_receipts"] = remaining
	}
	return mongoReturnDataReceipt{Copied: counts, Deferred: deferred}, nil
}

func (s *Store) projectMongoReturnCredentialReceipt(ctx context.Context, rows *mongoArchiveRows, record taskResultReceipt) error {
	id := record.ID
	if _, duplicate := rows.credentialReceipts[id]; duplicate {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return contains duplicate credential receipt coordinates.")
	}
	if _, known := rows.projects[id.Scope]; !known {
		var project archivedMongoProject
		if err := s.findMongoReturnReceiptReference(ctx, projectCollection, id.Scope, &project); err != nil {
			return err
		}
		rows.projects[id.Scope] = project
	}
	var agentRef string
	switch id.Kind {
	case storage.CredentialRenewalKind:
		var meta storage.RuntimeCredentialMetadata
		if err := json.Unmarshal(record.Body, &meta); err != nil || !identifier.MatchString(meta.Actor.ID) {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return credential renewal has invalid Agent metadata.")
		}
		agentRef = meta.Actor.ID
	case storage.AgentDeactivationKind:
		key := storage.CommandKey{Project: id.Scope.Project, Principal: id.Principal, Kind: id.Kind, RequestID: id.Request}
		saved, err := storage.DecodeAgentDeactivationReceipt(key, storage.Receipt{Fingerprint: record.Fingerprint,
			CredentialFingerprint: record.CredentialFingerprint, Body: record.Body})
		if err != nil {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return Agent deactivation receipt is inconsistent.")
		}
		agentRef = saved.AgentID
	case storage.ProjectGrantKind:
		key := storage.CommandKey{Project: id.Scope.Project, Principal: id.Principal, Kind: id.Kind, RequestID: id.Request}
		saved, err := storage.DecodeProjectGrantReceipt(key, storage.Receipt{Fingerprint: record.Fingerprint,
			CredentialFingerprint: record.CredentialFingerprint, Body: record.Body})
		if err != nil {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return project grant receipt is inconsistent.")
		}
		agentRef = saved.AgentID
		keyGrant := grantID{Tenant: rows.tenant, Project: id.Scope.Project, Actor: agentRef}
		if _, known := rows.grants[keyGrant]; !known {
			var grant managedGrant
			if err := s.findMongoReturnReceiptReference(ctx, grantCollection, keyGrant, &grant); err != nil {
				return err
			}
			rows.grants[keyGrant] = grant
		}
	}
	if agentRef != "" {
		key := agentID{Tenant: rows.tenant, Actor: agentRef}
		if _, known := rows.agents[key]; !known {
			var agent archivedMongoAgent
			if err := s.findMongoReturnReceiptReference(ctx, agentCollection, key, &agent); err != nil {
				return err
			}
			rows.agents[key] = agent
		}
	}
	rows.credentialReceipts[id] = record
	return nil
}

func (s *Store) projectMongoReturnWritebackReceipt(ctx context.Context, rows *mongoArchiveRows, record taskResultReceipt) error {
	id := record.ID
	var body storage.TaskWritebackRecord
	if _, duplicate := rows.writebackReceipts[id]; duplicate || json.Unmarshal(record.Body, &body) != nil ||
		storage.ValidateTaskWritebackReport(body.Report) != nil {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return contains an invalid or duplicate writeback receipt.")
	}
	key := planID{Scope: id.Scope, Change: strings.TrimPrefix(id.Kind, "writeback:")}
	if _, known := rows.plans[key]; !known {
		var plan planDocument
		if err := s.findMongoReturnReceiptReference(ctx, planCollection, key, &plan); err != nil {
			return err
		}
		rows.plans[key] = plan
	}
	for _, item := range body.Report.Tasks {
		key := taskID{Scope: id.Scope, Task: item.TaskID}
		if _, known := rows.tasks[key]; !known {
			var task taskDocument
			if err := s.findMongoReturnReceiptReference(ctx, taskCollection, key, &task); err != nil {
				return err
			}
			rows.tasks[key] = task
		}
	}
	rows.writebackReceipts[id] = record
	return nil
}

func (s *Store) findMongoReturnReceiptReference(ctx context.Context, collection string, id, row any) error {
	err := s.db.Collection(collection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return mongoReturnCoreMismatch(collection)
	}
	return err
}
