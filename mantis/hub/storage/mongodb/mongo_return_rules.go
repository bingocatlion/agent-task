// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"maps"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

var mongoReturnRuleCollections = []string{ruleSetCollection, ruleFileCollection, ruleReleaseCollection, ruleReleaseFileCollection,
	ruleSetBindingCollection, ruleOverrideCollection, ruleGrantCollection, ruleSyncCollection}

// StagePostgresReturnRules verifies and stages the immutable catalog and workspace history together.
func (s *Store) StagePostgresReturnRules(ctx context.Context, targetID string, source storage.MongoReturnModernRules) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	frozen := source.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: source.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, wanted.ReturnID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnRules(ctx, wanted, source)
	})
}

func (s *Store) stageMongoReturnRules(ctx context.Context, wanted storage.MongoReturnReservation, source storage.MongoReturnModernRules) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.LegacyRules == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return legacy rules before staging rule sets.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	rows, err := s.projectMongoReturnRuleRows(ctx, wanted.Tenant, source)
	if err != nil {
		return empty, err
	}
	documents := mongoReturnRuleDocuments(rows)
	receipt, err := mongoReturnRuleReceipt(source.Source.Rows, gate.LegacyRules.Deferred, documents, len(rows.ruleSyncReceipts))
	if err != nil {
		return empty, err
	}
	write := gate.Rules == nil
	if write {
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
	} else if !maps.Equal(gate.Rules.Copied, receipt.Copied) || !maps.Equal(gate.Rules.Deferred, receipt.Deferred) {
		return empty, fault("TARGET_MISMATCH", "The MongoDB return rule receipt differs from the verified source.")
	}
	if err := s.writeMongoReturnRuleReceipts(ctx, rows.ruleSyncReceipts, write); err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	if !write {
		return result, s.checkMongoReturnRows(ctx, mongoReturnRuleCollections, documents)
	}
	return result, s.writeMongoReturnRows(ctx, gate, "rules", mongoReturnRuleCollections, documents, receipt)
}

func mongoReturnRuleDocuments(rows mongoArchiveRows) map[string][]any {
	docs := make(map[string][]any, len(mongoReturnRuleCollections))
	appendMongoReturnRuleRows(docs, ruleSetCollection, rows.ruleSets)
	appendMongoReturnRuleRows(docs, ruleFileCollection, rows.ruleFiles)
	appendMongoReturnRuleRows(docs, ruleReleaseCollection, rows.ruleReleases)
	appendMongoReturnRuleRows(docs, ruleReleaseFileCollection, rows.ruleReleaseFiles)
	appendMongoReturnRuleRows(docs, ruleSetBindingCollection, rows.ruleBindings)
	appendMongoReturnRuleRows(docs, ruleOverrideCollection, rows.ruleOverrides)
	appendMongoReturnRuleRows(docs, ruleGrantCollection, rows.ruleGrants)
	appendMongoReturnRuleRows(docs, ruleSyncCollection, rows.ruleSyncStates)
	return docs
}

func appendMongoReturnRuleRows[K comparable, V any](docs map[string][]any, collection string, rows map[K]V) {
	for _, row := range rows {
		docs[collection] = append(docs[collection], row)
	}
}

func mongoReturnRuleReceipt(source, previous map[string]int64, documents map[string][]any, receipts int) (mongoReturnDataReceipt, error) {
	deferred := make(map[string]int64, len(previous))
	maps.Copy(deferred, previous)
	copied := make(map[string]int64, len(mongoReturnRuleCollections)+1)
	for _, name := range mongoReturnRuleCollections {
		count := int64(len(documents[name]))
		if count != source[name] || count != previous[name] {
			return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return rule count differs for "+name+".")
		}
		delete(deferred, name)
		copied[name] = count
	}
	remaining := previous["command_receipts"] - int64(receipts)
	if remaining < 0 {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return rule receipt count does not match the preceding receipt.")
	}
	if remaining == 0 {
		delete(deferred, "command_receipts")
	} else {
		deferred["command_receipts"] = remaining
	}
	copied["rule_sync_receipts"] = int64(receipts)
	return mongoReturnDataReceipt{Copied: copied, Deferred: deferred}, nil
}

func (s *Store) writeMongoReturnRuleReceipts(ctx context.Context, receipts map[receiptID]taskResultReceipt, write bool) error {
	for id, row := range receipts {
		if err := s.storeMongoReturnResultReceipt(ctx, id, storage.Receipt{Fingerprint: row.Fingerprint, Body: row.Body}, write); err != nil {
			return err
		}
	}
	return s.checkMongoReturnRowCount(ctx, receiptCollection, bson.D{{Key: "_id.kind", Value: ruleSyncCommand}}, int64(len(receipts)))
}
