// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"maps"
	"strings"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

var mongoReturnLegacyCollections = []string{legacyRuleHeadCollection, legacyRuleVersionCollection, legacyRuleBindingCollection}

// StagePostgresReturnLegacyRules rebuilds the native heads from original revisions in one fenced transaction.
func (s *Store) StagePostgresReturnLegacyRules(ctx context.Context, targetID string, source storage.MongoReturnLegacyRules) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	frozen := source.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: source.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, wanted.ReturnID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnLegacyRules(ctx, wanted, source)
	})
}

func (s *Store) stageMongoReturnLegacyRules(ctx context.Context, wanted storage.MongoReturnReservation, source storage.MongoReturnLegacyRules) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.Plans == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return OpenSpec history before staging legacy rules.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	documents, receipt, err := s.projectMongoReturnLegacyRules(ctx, wanted.Tenant, source, gate.Plans.Deferred)
	if err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	write := gate.LegacyRules == nil
	if write {
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
	}
	rows := make(map[receiptID]taskResultReceipt, len(source.Receipts))
	for _, receipt := range source.Receipts {
		key := catalogReceiptCoordinate(receipt.RuleCatalogReceiptKey)
		id := projectCommandReceiptID(projectID{Tenant: wanted.Tenant, Project: key.Project}, key)
		rows[id] = taskResultReceipt{ID: id, Count: 1, Fingerprint: receipt.Fingerprint, Body: receipt.Body}
	}
	if err := s.writeMongoReturnRuleReceipts(ctx, rows, bson.D{{Key: "_id.kind", Value: storage.LegacyRulePublishKind}}, write); err != nil {
		return empty, err
	}
	if !write {
		if !maps.Equal(gate.LegacyRules.Copied, receipt.Copied) || !maps.Equal(gate.LegacyRules.Deferred, receipt.Deferred) {
			return empty, fault("TARGET_MISMATCH", "The MongoDB return legacy rule receipt differs from the verified source.")
		}
		return result, s.checkMongoReturnRows(ctx, mongoReturnLegacyCollections, documents)
	}
	return result, s.writeMongoReturnRows(ctx, gate, "legacy_rules", mongoReturnLegacyCollections, documents, receipt)
}

func (s *Store) projectMongoReturnLegacyRules(ctx context.Context, tenant string, source storage.MongoReturnLegacyRules,
	previous map[string]int64) (map[string][]any, mongoReturnDataReceipt, error) {
	var empty mongoReturnDataReceipt
	versions, bindings := int64(len(source.Rules)), int64(len(source.Bindings))
	if versions != source.Source.Rows["rules"] || versions != previous["rules"] ||
		bindings != source.Source.Rows["rule_bindings"] || bindings != previous["rule_bindings"] {
		return nil, empty, fault("SOURCE_MISMATCH", "The PostgreSQL return legacy rule counts do not match the verified source.")
	}
	deferred := make(map[string]int64, len(previous)+1)
	maps.Copy(deferred, previous)
	delete(deferred, "rules")
	delete(deferred, "rule_bindings")
	documents, heads, err := mongoReturnLegacyVersions(ctx, tenant, source.Rules)
	if err != nil {
		return nil, empty, err
	}
	if err := s.projectMongoReturnLegacyBindings(ctx, tenant, source.Bindings, documents, heads); err != nil {
		return nil, empty, err
	}
	copied := map[string]int64{"rules": versions, "rule_bindings": bindings, legacyRuleHeadCollection: int64(len(heads))}
	const receipts = "legacy_rule_publish_receipts"
	count := int64(len(source.Receipts))
	if count != source.Source.Rows[receipts] || count != previous[receipts] {
		return nil, empty, fault("SOURCE_MISMATCH", "The PostgreSQL return legacy publication receipt count differs.")
	}
	if err := storage.ValidateLegacyRuleReceipts(source.Rules, source.Receipts); err != nil {
		return nil, empty, fault("SOURCE_MISMATCH", "The PostgreSQL return legacy publication receipts are inconsistent: "+err.Error())
	}
	if count != 0 {
		copied[receipts] = count
		delete(deferred, receipts)
	}
	return documents, mongoReturnDataReceipt{Copied: copied, Deferred: deferred}, nil
}

func mongoReturnLegacyVersions(ctx context.Context, tenant string, rules []storage.Rule) (map[string][]any, map[legacyRuleID]legacyRuleHead, error) {
	documents := make(map[string][]any, len(mongoReturnLegacyCollections))
	heads := make(map[legacyRuleID]legacyRuleHead)
	for _, item := range rules {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		id := legacyRuleID{Tenant: tenant, Slug: item.Slug}
		if !identifier.MatchString(item.Slug) || item.Version < 1 || item.Version-1 != heads[id].Version || item.Author != archiveOwner ||
			item.Created.IsZero() || strings.TrimSpace(item.Body) == "" || !utf8.ValidString(item.Body) || len(item.Body) > maxLegacyRuleBody {
			return nil, nil, fault("SOURCE_MISMATCH", "A PostgreSQL return legacy rule has invalid coordinates, author or revision history.")
		}
		created := item.Created.UTC()
		documents[legacyRuleVersionCollection] = append(documents[legacyRuleVersionCollection], legacyRuleDocument{
			ID: legacyRuleVersionID{Rule: id, Version: item.Version}, Body: item.Body, Author: item.Author, Created: created})
		heads[id] = legacyRuleHead{ID: id, Version: item.Version, Created: created}
	}
	for _, head := range heads {
		documents[legacyRuleHeadCollection] = append(documents[legacyRuleHeadCollection], head)
	}
	return documents, heads, nil
}

func (s *Store) projectMongoReturnLegacyBindings(ctx context.Context, tenant string, bindings []storage.RuleBinding,
	documents map[string][]any, heads map[legacyRuleID]legacyRuleHead) error {
	projects := make(map[projectID]bool)
	seen := make(map[legacyRuleBindingID]bool)
	for _, item := range bindings {
		project := projectID{Tenant: tenant, Project: item.Project}
		id := legacyRuleBindingID{Scope: project, Slug: item.Slug}
		head, found := heads[legacyRuleID{Tenant: tenant, Slug: item.Slug}]
		if seen[id] || !identifier.MatchString(item.Project) || !found ||
			(item.Version != nil && (*item.Version < 1 || *item.Version > head.Version)) {
			return fault("SOURCE_MISMATCH", "A PostgreSQL return legacy rule binding references an invalid project or revision.")
		}
		if !projects[project] {
			if err := s.checkMongoReturnMemoryReference(ctx, projectCollection, project); err != nil {
				return err
			}
			projects[project] = true
		}
		seen[id] = true
		documents[legacyRuleBindingCollection] = append(documents[legacyRuleBindingCollection], legacyRuleBinding{
			ID: id, Version: item.Version, Priority: item.Priority})
	}
	return nil
}
