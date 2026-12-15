// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
)

func ruleKey(id string) assetCatalogKey { return assetCatalogKey{kind: assetKindRule, id: id} }

func decodeAssetRule(record assetCatalogRecord) (domain.RuleDefinition, error) {
	var rule domain.RuleDefinition
	if len(record.files) != 0 || json.Unmarshal(record.payload, &rule) != nil || rule.ID != record.key.id ||
		rule.ProjectID != "" && !validProjectID(rule.ProjectID) {
		return domain.RuleDefinition{}, errAssetCatalogInvalid
	}
	return rule, nil
}

func (r *AssetsRepo) Rule(id string) (domain.RuleDefinition, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	record, found, err := r.readAsset(ctx, ruleKey(id))
	if err != nil || !found {
		return domain.RuleDefinition{}, false
	}
	rule, err := decodeAssetRule(record)
	return rule, err == nil
}

func (r *AssetsRepo) Rules() []domain.RuleDefinition {
	rows, err := r.listAssets(context.Background(), assetKindRule, "")
	if err != nil {
		return []domain.RuleDefinition{}
	}
	out := make([]domain.RuleDefinition, 0, len(rows))
	for _, record := range rows {
		rule, err := decodeAssetRule(record)
		if err != nil {
			return []domain.RuleDefinition{}
		}
		out = append(out, rule)
	}
	slices.SortFunc(out, func(a, b domain.RuleDefinition) int {
		if order := cmp.Compare(b.Priority, a.Priority); order != 0 {
			return order
		}
		return cmp.Compare(b.ID, a.ID)
	})
	return out
}

func (r *AssetsRepo) SaveRule(rule, previous domain.RuleDefinition) error {
	return r.saveRule(rule, &previous)
}
func (r *AssetsRepo) PutRule(rule domain.RuleDefinition) error { return r.saveRule(rule, nil) }

func (r *AssetsRepo) saveRule(rule domain.RuleDefinition, previous *domain.RuleDefinition) error {
	if !validProjectID(rule.ID) || rule.ProjectID != "" && !validProjectID(rule.ProjectID) {
		return apperr.New(apperr.Invalid, "invalid rule ID or project")
	}
	return r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		next := rule
		record, found, err := tx.read(ruleKey(rule.ID))
		if err != nil {
			return err
		}
		var current domain.RuleDefinition
		if found {
			current, err = decodeAssetRule(record)
			if err != nil {
				return err
			}
		}
		if previous != nil {
			if current.ID != previous.ID || current.ProjectID != previous.ProjectID ||
				current.ProjectID != "" && next.ProjectID != "" && next.ProjectID != current.ProjectID ||
				!previous.UpdatedAt.IsZero() && !current.UpdatedAt.Equal(previous.UpdatedAt) {
				return assetstore.ErrChanged
			}
			next.ProjectID = domain.KeepCatalogProjectID(next.ProjectID, current.ProjectID)
		}
		return writeRuleInMutation(tx, next, current.UpdatedAt)
	})
}

func writeRuleInMutation(tx *assetCatalogMutation, rule domain.RuleDefinition, oldUpdatedAt time.Time) error {
	rule.UpdatedAt = roleMutationTime(tx.head.now, oldUpdatedAt)
	payload, err := json.Marshal(rule)
	if err != nil {
		return err
	}
	tx.put(assetCatalogRecord{key: ruleKey(rule.ID), payload: payload})
	return nil
}

func (r *AssetsRepo) DeleteRule(id string) error {
	return r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		key := ruleKey(id)
		record, found, err := tx.read(key)
		if err != nil {
			return err
		}
		if !found {
			return apperr.New(apperr.NotFound, "rule not found")
		}
		if _, err := decodeAssetRule(record); err != nil {
			return err
		}
		tx.delete(key)
		return nil
	})
}

func shareRuleInMutation(tx *assetCatalogMutation, id, project string) error {
	record, found, err := tx.read(ruleKey(id))
	if err != nil || !found {
		return err
	}
	rule, err := decodeAssetRule(record)
	if err != nil || rule.Shared || rule.ProjectID != "" && rule.ProjectID != project {
		return err
	}
	rule.Shared = true
	return writeRuleInMutation(tx, rule, rule.UpdatedAt)
}
