// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
)

type assetRoleRecord struct {
	Generation int64                   `json:"generation"`
	UpdatedAt  time.Time               `json:"updatedAt"`
	Definition *domain.AgentDefinition `json:"definition,omitempty"`
}

func roleKey(id string) assetCatalogKey { return assetCatalogKey{kind: assetKindAgent, id: id} }

func decodeAssetRole(record assetCatalogRecord) (assetRoleRecord, error) {
	var row assetRoleRecord
	if len(record.files) != 0 || json.Unmarshal(record.payload, &row) != nil || row.Generation <= 0 || row.UpdatedAt.IsZero() {
		return assetRoleRecord{}, errAssetCatalogInvalid
	}
	if role := row.Definition; role != nil && (role.ID != record.key.id || !role.UpdatedAt.Equal(row.UpdatedAt) ||
		role.ProjectID != "" && !validProjectID(role.ProjectID)) {
		return assetRoleRecord{}, errAssetCatalogInvalid
	}
	return row, nil
}

func (r *AssetsRepo) Agent(id string) (domain.AgentDefinition, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	row, found, err := r.readAsset(ctx, roleKey(id))
	if err != nil || !found {
		return domain.AgentDefinition{}, false
	}
	role, err := decodeAssetRole(row)
	if err != nil || role.Definition == nil {
		return domain.AgentDefinition{}, false
	}
	return *role.Definition, true
}

func (r *AssetsRepo) Agents() []domain.AgentDefinition {
	rows, err := r.listAssets(context.Background(), assetKindAgent, "")
	if err != nil {
		return []domain.AgentDefinition{}
	}
	out := make([]domain.AgentDefinition, 0, len(rows))
	for _, record := range rows {
		row, err := decodeAssetRole(record)
		if err != nil {
			return []domain.AgentDefinition{}
		}
		if row.Definition != nil {
			out = append(out, *row.Definition)
		}
	}
	slices.SortFunc(out, func(a, b domain.AgentDefinition) int {
		if order := cmp.Compare(a.Name, b.Name); order != 0 {
			return order
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return out
}

func (r *AssetsRepo) PutAgent(role domain.AgentDefinition) error { return r.saveAgent(role, nil) }
func (r *AssetsRepo) SaveAgent(role, previous domain.AgentDefinition) error {
	return r.saveAgent(role, &previous)
}

func (r *AssetsRepo) saveAgent(role domain.AgentDefinition, previous *domain.AgentDefinition) error {
	proposed, err := prepareAssetRole(role)
	if err != nil {
		return err
	}
	return r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		row, err := assetRoleInMutation(tx, proposed.ID)
		if err != nil {
			return err
		}
		var old domain.AgentDefinition
		if row.Definition != nil {
			old = *row.Definition
		}
		if previous != nil && (old.ID != previous.ID || old.ProjectID != previous.ProjectID ||
			old.ProjectID != "" && proposed.ProjectID != "" && old.ProjectID != proposed.ProjectID ||
			!previous.UpdatedAt.IsZero() && !sameAssetRoleSnapshot(old, *previous)) {
			return assetstore.ErrChanged
		}
		_, err = writeRoleInMutation(tx, row, proposed, previous != nil && proposed.Shared)
		return err
	})
}

func assetRoleInMutation(tx *assetCatalogMutation, id string) (assetRoleRecord, error) {
	record, found, err := tx.read(roleKey(id))
	if err != nil || !found {
		return assetRoleRecord{}, err
	}
	return decodeAssetRole(record)
}

func roleMutationTime(now, last time.Time) time.Time {
	if !now.After(last) {
		return last.Add(time.Nanosecond)
	}
	return now
}

func writeRoleInMutation(tx *assetCatalogMutation, row assetRoleRecord, next domain.AgentDefinition, share bool) (domain.AgentDefinition, error) {
	next.UpdatedAt = roleMutationTime(tx.head.now, row.UpdatedAt)
	if row.Definition == nil {
		if row.Generation == math.MaxInt64 {
			return domain.AgentDefinition{}, errAssetCatalogInvalid
		}
		row.Generation++
	} else {
		next.ProjectID = domain.KeepCatalogProjectID(next.ProjectID, row.Definition.ProjectID)
		if err := snapshotAssetRole(tx, row.Generation, *row.Definition, next.UpdatedAt); err != nil {
			return domain.AgentDefinition{}, err
		}
	}
	row.UpdatedAt, row.Definition = next.UpdatedAt, &next
	if err := putRoleRecord(tx, next.ID, row); err != nil {
		return domain.AgentDefinition{}, err
	}
	if share {
		if err := shareRoleAssetsInMutation(tx, next); err != nil {
			return domain.AgentDefinition{}, err
		}
	}
	return next, nil
}

func putRoleRecord(tx *assetCatalogMutation, id string, row assetRoleRecord) error {
	payload, err := json.Marshal(row)
	if err != nil {
		return err
	}
	tx.put(assetCatalogRecord{key: roleKey(id), payload: payload})
	return nil
}

func (r *AssetsRepo) DeleteAgent(id string) error {
	return r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		row, err := assetRoleInMutation(tx, id)
		if err != nil {
			return err
		}
		if row.Definition == nil {
			return apperr.New(apperr.NotFound, "agent not found")
		}
		row.Definition = nil
		row.UpdatedAt = roleMutationTime(tx.head.now, row.UpdatedAt)
		return putRoleRecord(tx, id, row)
	})
}

func (r *AssetsRepo) ShareAgentAssets(role domain.AgentDefinition) error {
	return r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		row, err := assetRoleInMutation(tx, role.ID)
		if err != nil {
			return err
		}
		if row.Definition == nil || row.Definition.ProjectID != role.ProjectID || !row.Definition.Shared {
			return assetstore.ErrChanged
		}
		return shareRoleAssetsInMutation(tx, *row.Definition)
	})
}

func shareRoleAssetsInMutation(tx *assetCatalogMutation, role domain.AgentDefinition) error {
	rules, skills := slices.Clone(role.Rules), slices.Clone(role.Skills)
	slices.Sort(rules)
	slices.Sort(skills)
	for _, id := range slices.Compact(rules) {
		if err := shareRuleInMutation(tx, id, role.ProjectID); err != nil {
			return err
		}
	}
	for _, id := range slices.Compact(skills) {
		if err := shareSkillInMutation(tx, id, role.ProjectID); err != nil {
			return err
		}
	}
	return nil
}

func (r *AssetsRepo) ValidateWorkflowAgentScopes(ctx context.Context, workflow domain.WorkflowDefinition) error {
	project := strings.TrimSpace(workflow.ProjectID)
	if project == "" {
		return nil
	}
	return r.viewAssets(ctx, func(ctx context.Context) error {
		for _, node := range workflow.Nodes {
			id := strings.TrimSpace(node.AgentID)
			if node.Type != "agent" || id == "" || domain.IsPreviewBuildAgent(id) {
				continue
			}
			record, found, err := r.readAsset(ctx, roleKey(id))
			if err != nil {
				return err
			}
			if !found {
				return fmt.Errorf("角色 %q 不存在", id)
			}
			row, err := decodeAssetRole(record)
			if err != nil {
				return err
			}
			role := row.Definition
			if role == nil {
				return fmt.Errorf("角色 %q 不存在", id)
			}
			if role.ProjectID == "" || !domain.CatalogVisible(role.ProjectID, role.Shared, project) {
				return fmt.Errorf("角色 %q 不属于当前项目且尚未共享", role.Name)
			}
		}
		return nil
	})
}
