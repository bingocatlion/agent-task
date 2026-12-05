// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"errors"
	"maps"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

var mongoReturnTaskReceiptKinds = bson.A{"create-task", "edit-task", "reorder-task", "dependency_added", "dependency_removed",
	releaseTaskCommand, storage.TaskNoteCommand, storage.TaskCheckpointCommand, storage.PostgresCheckpointReceiptKind,
	storage.TaskHeartbeatCommand, reviewKind, handoffKind, "claim-task", "claim-next", handoffNextKind}

type mongoReturnTaskReceiptRows struct {
	headers   map[receiptID]taskResultReceipt
	documents map[string][]any
	claims    int
}

// StagePostgresReturnTaskReceipts restores idempotent task responses and sealed lease outcomes without reviving leases.
func (s *Store) StagePostgresReturnTaskReceipts(ctx context.Context, targetID string, source storage.MongoReturnTaskReceipts) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	frozen := source.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: source.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, wanted.ReturnID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnTaskReceipts(ctx, wanted, source)
	})
}

func (s *Store) stageMongoReturnTaskReceipts(ctx context.Context, wanted storage.MongoReturnReservation,
	source storage.MongoReturnTaskReceipts) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.ControlReceipts == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return credential and writeback receipts before staging task receipts.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	rows, err := s.projectMongoReturnTaskReceipts(ctx, wanted.Tenant, source.Receipts)
	if err != nil {
		return empty, err
	}
	receipt, err := mongoReturnTaskReceiptSummary(gate.ControlReceipts.Deferred, rows)
	if err != nil {
		return empty, err
	}
	write := gate.TaskReceipts == nil
	if write {
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
	} else if !maps.Equal(gate.TaskReceipts.Copied, receipt.Copied) || !maps.Equal(gate.TaskReceipts.Deferred, receipt.Deferred) {
		return empty, fault("TARGET_MISMATCH", "The MongoDB return task receipt totals differ from the verified source.")
	}
	if err := s.storeMongoReturnTaskHeaders(ctx, rows.headers, write); err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	if !write {
		return result, s.checkMongoReturnRows(ctx, []string{receiptItemCollection}, rows.documents)
	}
	return result, s.writeMongoReturnRows(ctx, gate, "task_receipts", []string{receiptItemCollection}, rows.documents, receipt)
}

func (s *Store) projectMongoReturnTaskReceipts(ctx context.Context, tenant string, source []storage.RuntimeArchiveReceipt) (mongoReturnTaskReceiptRows, error) {
	rows := mongoReturnTaskReceiptRows{headers: make(map[receiptID]taskResultReceipt, len(source)), documents: make(map[string][]any)}
	archive := mongoArchiveRows{tenant: tenant, projects: make(map[projectID]archivedMongoProject), agents: make(map[agentID]archivedMongoAgent),
		credentials: make(map[credentialID]archivedMongoCredential), commandReceipts: rows.headers,
		receiptItems: make(map[receiptID][]receiptItem)}
	seen := make(map[receiptID]bool, len(source))
	for _, item := range source {
		id, command, err := mongoReturnTaskReceiptKeys(tenant, item.CommandKey)
		if err != nil {
			return rows, err
		}
		if seen[command] {
			return rows, fault("SOURCE_MISMATCH", "The PostgreSQL return contains duplicate task receipt coordinates.")
		}
		seen[command] = true
		row := taskResultReceipt{ID: id, Fingerprint: item.Receipt.Fingerprint, CredentialFingerprint: item.Receipt.CredentialFingerprint,
			Count: 1, Body: item.Receipt.Body}
		if err := s.loadMongoReturnTaskReceiptReferences(ctx, &archive, row); err != nil {
			return rows, err
		}
		if id.Kind == "create-task" {
			items, err := mongoReturnTaskCreationItems(id, row.Body)
			if err != nil {
				return rows, err
			}
			row.Count, row.Body = len(items), nil
			archive.receiptItems[id] = items
			for _, entry := range items {
				rows.documents[receiptItemCollection] = append(rows.documents[receiptItemCollection], entry)
			}
		}
		rows.headers[id] = row
	}
	_, claims, err := archive.projectCommandReceipts(ctx)
	if err != nil {
		return rows, fault("SOURCE_MISMATCH", "The PostgreSQL task receipt projection is inconsistent: "+err.Error())
	}
	rows.claims = len(claims)
	return rows, nil
}

func mongoReturnTaskReceiptKeys(tenant string, original storage.CommandKey) (receiptID, receiptID, error) {
	id := projectCommandReceiptID(projectID{Tenant: tenant, Project: original.Project}, original)
	switch original.Kind {
	case "mongo-create-task":
		id.Kind = "create-task"
	case "mongo-save-checkpoint":
		id.Kind = storage.TaskCheckpointCommand
	case storage.TaskCheckpointCommand:
		id.Kind = storage.PostgresCheckpointReceiptKind
	case "create-task", "edit-task", "reorder-task", "dependency_added", "dependency_removed", releaseTaskCommand,
		storage.TaskNoteCommand, storage.TaskHeartbeatCommand, reviewKind, handoffKind, "claim-task", "claim-next", handoffNextKind:
	default:
		return id, id, fault("SOURCE_MISMATCH", "The PostgreSQL return contains an unsupported task receipt kind.")
	}
	command := id
	if command.Kind == storage.PostgresCheckpointReceiptKind {
		command.Kind = storage.TaskCheckpointCommand
	}
	return id, command, nil
}

func mongoReturnTaskCreationItems(id receiptID, body []byte) ([]receiptItem, error) {
	single := bytes.HasPrefix(bytes.TrimSpace(body), []byte("{"))
	tasks, err := storage.DecodeNativeTaskCreationReceipt(body, single)
	if err != nil || len(tasks) == 0 || len(tasks) > storage.MaxTaskBatch {
		return nil, fault("SOURCE_MISMATCH", "A PostgreSQL return task creation receipt has invalid response items.")
	}
	items := make([]receiptItem, len(tasks))
	for i, task := range tasks {
		items[i] = receiptItem{ID: receiptItemID{Receipt: id, Ordinal: i}, Value: task}
	}
	return items, nil
}

func (s *Store) loadMongoReturnTaskReceiptReferences(ctx context.Context, archive *mongoArchiveRows, row taskResultReceipt) error {
	id := row.ID
	if _, known := archive.projects[id.Scope]; !known {
		var project archivedMongoProject
		if err := s.findMongoReturnReceiptReference(ctx, projectCollection, id.Scope, &project); err != nil {
			return err
		}
		archive.projects[id.Scope] = project
	}
	actor := agentID{Tenant: archive.tenant, Actor: id.Principal}
	if _, known := archive.agents[actor]; !known {
		var agent archivedMongoAgent
		if err := s.findMongoReturnReceiptReference(ctx, agentCollection, actor, &agent); err != nil {
			return err
		}
		archive.agents[actor] = agent
	}
	if id.Kind == "claim-task" || id.Kind == "claim-next" || id.Kind == handoffNextKind {
		key := credentialID{Tenant: archive.tenant, Digest: row.CredentialFingerprint}
		if _, known := archive.credentials[key]; !known {
			var token archivedMongoCredential
			if err := s.findMongoReturnReceiptReference(ctx, credentialCollection, key, &token); err != nil {
				return err
			}
			archive.credentials[key] = token
		}
	}
	return nil
}

func (s *Store) storeMongoReturnTaskHeaders(ctx context.Context, headers map[receiptID]taskResultReceipt, write bool) error {
	for id, row := range headers {
		if id.Kind != "create-task" {
			if err := s.storeMongoReturnResultReceipt(ctx, id, storage.Receipt{Fingerprint: row.Fingerprint,
				CredentialFingerprint: row.CredentialFingerprint, Body: row.Body}, write); err != nil {
				return err
			}
			continue
		}
		if write {
			_, err := s.db.Collection(receiptCollection).InsertOne(ctx, taskReceipt{ID: id, Fingerprint: row.Fingerprint, Count: row.Count})
			if mongo.IsDuplicateKeyError(err) {
				return mongoReturnCoreMismatch(receiptCollection)
			}
			if err != nil {
				return err
			}
			continue
		}
		var actual taskResultReceipt
		err := s.db.Collection(receiptCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&actual)
		if errors.Is(err, mongo.ErrNoDocuments) || (err == nil && (actual.ID != id || actual.Count != row.Count ||
			actual.Fingerprint != row.Fingerprint || actual.CredentialFingerprint != "" || len(actual.Body) != 0)) {
			return mongoReturnCoreMismatch(receiptCollection)
		}
		if err != nil {
			return err
		}
	}
	filter := bson.D{{Key: "_id.kind", Value: bson.D{{Key: "$in", Value: mongoReturnTaskReceiptKinds}}}}
	return s.checkMongoReturnRowCount(ctx, receiptCollection, filter, int64(len(headers)))
}

func mongoReturnTaskReceiptSummary(previous map[string]int64, rows mongoReturnTaskReceiptRows) (mongoReturnDataReceipt, error) {
	remaining := previous["command_receipts"] - int64(len(rows.headers))
	if remaining < 0 {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL task receipt count exceeds its remaining source receipts.")
	}
	deferred := maps.Clone(previous)
	if remaining == 0 {
		delete(deferred, "command_receipts")
	} else {
		deferred["command_receipts"] = remaining
	}
	return mongoReturnDataReceipt{Copied: map[string]int64{"task_command_receipts": int64(len(rows.headers) - rows.claims),
		"sealed_claim_receipts": int64(rows.claims), "task_receipt_items": int64(len(rows.documents[receiptItemCollection]))},
		Deferred: deferred}, nil
}
