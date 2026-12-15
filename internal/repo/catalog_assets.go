// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"encoding/json"
	"errors"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"gorm.io/gorm"
)

var _ assetstore.Store = (*CatalogRepo)(nil)
var _ assetstore.EvaluationAgents = (*CatalogRepo)(nil)

func lockedAsset[T any](r *CatalogRepo, table, id string) (T, string, error) {
	return readCatalogAsset[T](r.locking(r.DB), table, id)
}

func readCatalogAsset[T any](db *gorm.DB, table, id string) (T, string, error) {
	var value T
	var row payloadRow
	err := db.Table(table).Select("id", "payload").Where("id = ?", id).Take(&row).Error
	if err != nil {
		return value, "", err
	}
	err = json.Unmarshal(row.Payload, &value)
	return value, row.ID, err
}

func authorizedAssetWrite(err error, id, projectID, previousID, previousProjectID string) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		if previousID != "" {
			return assetstore.ErrChanged
		}
		return nil
	}
	if err != nil {
		return err
	}
	if id != previousID || projectID != previousProjectID {
		return assetstore.ErrChanged
	}
	return nil
}

func (r *CatalogRepo) ReadAgentForEvaluation(id string) (domain.AgentDefinition, bool, error) {
	if id == "" {
		return domain.AgentDefinition{}, false, nil
	}
	agent, storedID, err := readCatalogAsset[domain.AgentDefinition](r.DB, "agents", id)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.AgentDefinition{}, false, nil
	}
	return agent, storedID != "" && err == nil, err
}

func (r *CatalogRepo) SaveAgent(v, previous domain.AgentDefinition) error {
	return r.saveAuthorizedAgent(v, previous, false)
}

func (r *CatalogRepo) SaveAgentForEvaluation(v, previous domain.AgentDefinition) error {
	return r.saveAuthorizedAgent(v, previous, true)
}

func (r *CatalogRepo) saveAuthorizedAgent(v, previous domain.AgentDefinition, compareVersion bool) error {
	return r.catalogWrite(func(tx *CatalogRepo) error {
		old, id, err := lockedAsset[domain.AgentDefinition](tx, "agents", v.ID)
		if err := authorizedAssetWrite(err, id, old.ProjectID, previous.ID, previous.ProjectID); err != nil {
			return err
		}
		if compareVersion && (v.Shared || id != "" && (old.Shared || old.Version != previous.Version ||
			!old.UpdatedAt.Equal(previous.UpdatedAt) || v.ProjectID != previous.ProjectID)) {
			return assetstore.ErrChanged
		}
		if id != "" {
			v.ID = id
		}
		if err := tx.writeAgent(v, old, id == ""); err != nil {
			return err
		}
		if v.Shared {
			return tx.ShareAgentAssets(v)
		}
		return nil
	})
}

func (r *CatalogRepo) SaveRule(v, previous domain.RuleDefinition) error {
	return r.catalogWrite(func(tx *CatalogRepo) error {
		old, id, err := lockedAsset[domain.RuleDefinition](tx, "rules", v.ID)
		if err := authorizedAssetWrite(err, id, old.ProjectID, previous.ID, previous.ProjectID); err != nil {
			return err
		}
		if id == "" {
			return createCatalogAsset(tx.DB, "rules", ruleValues(v))
		}
		v.ID = id
		return tx.PutRule(v)
	})
}

func (r *CatalogRepo) SaveSkillMetadata(v, previous domain.SkillDefinition) error {
	return r.catalogWrite(func(tx *CatalogRepo) error {
		old, id, err := lockedAsset[domain.SkillDefinition](tx, "skills", v.ID)
		if err := authorizedAssetWrite(err, id, old.ProjectID, previous.ID, previous.ProjectID); err != nil {
			return err
		}
		if id == "" {
			return assetstore.ErrChanged
		}
		v.ID = id
		v.FileRefs, v.Files, v.Content, v.Source = old.FileRefs, old.Files, old.Content, old.Source
		return tx.PutSkill(v)
	})
}

func (r *CatalogRepo) UpdateSkillSource(previous domain.SkillDefinition, next domain.SkillSource, files []assetstore.FileInput) error {
	return r.catalogWrite(func(tx *CatalogRepo) error {
		current, id, err := lockedAsset[domain.SkillDefinition](tx, "skills", previous.ID)
		if err := authorizedAssetWrite(err, id, current.ProjectID, previous.ID, previous.ProjectID); err != nil {
			return err
		}
		source, expected := current.Source, previous.Source
		if source == nil || expected == nil || source.Provider != expected.Provider || source.Namespace != expected.Namespace ||
			source.Slug != expected.Slug || source.Version != expected.Version || !source.InstalledAt.Equal(expected.InstalledAt) ||
			!source.UpdatedAt.Equal(expected.UpdatedAt) {
			return assetstore.ErrChanged
		}
		current.ID, current.Source = id, &next
		return tx.PutSkillSnapshot(current, files, false)
	})
}

func createCatalogAsset(db *gorm.DB, table string, values map[string]any) error {
	err := db.Table(table).Create(values).Error
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return assetstore.ErrChanged
	}
	return err
}

func (r *CatalogRepo) AgentRevisions(id string) []domain.DefinitionRevision {
	return r.Revisions("agent", id)
}

func (r *CatalogRepo) AgentRevision(id, revisionID string) (domain.DefinitionRevision, bool) {
	item, ok := r.Revision(revisionID)
	if !ok || item.Kind != "agent" || item.EntityID != id {
		return domain.DefinitionRevision{}, false
	}
	return item, true
}
