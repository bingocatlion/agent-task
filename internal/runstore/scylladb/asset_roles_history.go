// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
)

const assetRoleHistoryLimit = 20

func assetRoleHistoryPrefix(generation int64, project string) string {
	return fmt.Sprintf("%016x:%x:", generation, sha256.Sum256([]byte(project)))
}

func assetRoleRevisionID(key assetCatalogKey) string {
	return "role-" + base64.RawURLEncoding.EncodeToString([]byte(key.id)) + "." + key.variant
}

func assetRoleHistoryKey(id string) (assetCatalogKey, bool) {
	if len(id) > 512 {
		return assetCatalogKey{}, false
	}
	encoded, ok := strings.CutPrefix(id, "role-")
	if !ok {
		return assetCatalogKey{}, false
	}
	key, suffix, ok := strings.Cut(encoded, ".")
	decoded, err := base64.RawURLEncoding.DecodeString(key)
	row := assetCatalogKey{kind: assetKindAgentHistory, id: string(decoded), variant: suffix}
	return row, ok && err == nil && validAssetCatalogKey(row) && assetRoleRevisionID(row) == id
}

func snapshotAssetRole(tx *assetCatalogMutation, generation int64, old domain.AgentDefinition, now time.Time) error {
	if tx.head.revision >= math.MaxInt {
		return errAssetCatalogInvalid
	}
	sequence := tx.head.revision + 1
	key := assetCatalogKey{kind: assetKindAgentHistory, id: old.ID, variant: assetRoleHistoryPrefix(generation, old.ProjectID) + fmt.Sprintf("%016x", sequence)}
	payload, err := json.Marshal(old)
	if err != nil {
		return err
	}
	revision := domain.DefinitionRevision{ID: assetRoleRevisionID(key), Kind: "agent", EntityID: old.ID, Name: old.Name, Version: old.Version,
		Revision: int(sequence), Summary: fmt.Sprintf("%s v%d #%d", old.Name, old.Version, sequence), Payload: payload, CreatedAt: now}
	payload, err = json.Marshal(revision)
	if err != nil {
		return err
	}
	tx.put(assetCatalogRecord{key: key, payload: payload})
	return nil
}

func decodeAssetRoleRevision(record assetCatalogRecord, generation int64, project string) (domain.DefinitionRevision, domain.AgentDefinition, error) {
	var revision domain.DefinitionRevision
	var role domain.AgentDefinition
	if len(record.files) != 0 || json.Unmarshal(record.payload, &revision) != nil || json.Unmarshal(revision.Payload, &role) != nil ||
		revision.ID != assetRoleRevisionID(record.key) || revision.Kind != "agent" || revision.EntityID != record.key.id ||
		role.ID != record.key.id || role.ProjectID != project || role.Version != revision.Version || role.Name != revision.Name || revision.CreatedAt.IsZero() ||
		revision.Revision <= 0 || record.key.variant != assetRoleHistoryPrefix(generation, project)+fmt.Sprintf("%016x", revision.Revision) {
		return domain.DefinitionRevision{}, domain.AgentDefinition{}, errAssetCatalogInvalid
	}
	return revision, role, nil
}

func sameAssetRoleSnapshot(current, previous domain.AgentDefinition) bool {
	return current.ID == previous.ID && current.ProjectID == previous.ProjectID && current.Shared == previous.Shared &&
		current.Version == previous.Version && current.UpdatedAt.Equal(previous.UpdatedAt)
}

func (r *AssetsRepo) historyRole(ctx context.Context, id string, expected *domain.AgentDefinition) (assetRoleRecord, bool, error) {
	row, found, err := r.readAsset(ctx, roleKey(id))
	if err != nil {
		return assetRoleRecord{}, false, err
	}
	if !found {
		if expected != nil {
			return assetRoleRecord{}, false, assetstore.ErrChanged
		}
		return assetRoleRecord{}, false, nil
	}
	current, err := decodeAssetRole(row)
	if err != nil {
		return assetRoleRecord{}, false, err
	}
	if expected != nil && (current.Definition == nil || !sameAssetRoleSnapshot(*current.Definition, *expected)) {
		return assetRoleRecord{}, false, assetstore.ErrChanged
	}
	return current, current.Definition != nil, nil
}

func (r *AssetsRepo) AgentRevisions(id string) []domain.DefinitionRevision {
	revisions, err := r.readAgentRevisions(id, nil)
	if err != nil {
		return []domain.DefinitionRevision{}
	}
	return revisions
}

func (r *AssetsRepo) AgentRevisionsForSnapshot(agent domain.AgentDefinition) ([]domain.DefinitionRevision, error) {
	return r.readAgentRevisions(agent.ID, &agent)
}

func (r *AssetsRepo) readAgentRevisions(id string, expected *domain.AgentDefinition) ([]domain.DefinitionRevision, error) {
	out := make([]domain.DefinitionRevision, 0)
	err := r.viewAssets(context.Background(), func(ctx context.Context) error {
		out = out[:0]
		role, found, err := r.historyRole(ctx, id, expected)
		if err != nil || !found {
			return err
		}
		prefix := assetRoleHistoryPrefix(role.Generation, role.Definition.ProjectID)
		upper := strings.TrimSuffix(prefix, ":") + ";"
		rows, err := r.assetRows(ctx, assetKindAgentHistory, id, prefix, upper, assetRoleHistoryLimit)
		if err != nil {
			return err
		}
		for _, row := range rows {
			revision, _, err := decodeAssetRoleRevision(row, role.Generation, role.Definition.ProjectID)
			if err != nil {
				return err
			}
			out = append(out, revision)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (r *AssetsRepo) AgentRevision(id, revisionID string) (domain.DefinitionRevision, bool) {
	revision, found, err := r.readAgentRevision(id, revisionID, nil)
	return revision, found && err == nil
}

func (r *AssetsRepo) AgentRevisionForSnapshot(agent domain.AgentDefinition, revisionID string) (domain.DefinitionRevision, bool, error) {
	return r.readAgentRevision(agent.ID, revisionID, &agent)
}

func (r *AssetsRepo) readAgentRevision(id, revisionID string, expected *domain.AgentDefinition) (domain.DefinitionRevision, bool, error) {
	key, ok := assetRoleHistoryKey(revisionID)
	if !ok || key.id != id {
		return domain.DefinitionRevision{}, false, nil
	}
	var revision domain.DefinitionRevision
	var found bool
	err := r.viewAssets(context.Background(), func(ctx context.Context) error {
		revision, found = domain.DefinitionRevision{}, false
		row, exists, err := r.historyRole(ctx, id, expected)
		if err != nil || !exists {
			return err
		}
		if !strings.HasPrefix(key.variant, assetRoleHistoryPrefix(row.Generation, row.Definition.ProjectID)) {
			return nil
		}
		record, exists, err := r.readAsset(ctx, key)
		if err != nil || !exists {
			return err
		}
		revision, _, err = decodeAssetRoleRevision(record, row.Generation, row.Definition.ProjectID)
		found = err == nil
		return err
	})
	if err != nil {
		return domain.DefinitionRevision{}, false, err
	}
	return revision, found, nil
}

func (r *AssetsRepo) RestoreAgentRevision(revisionID string) (domain.AgentDefinition, error) {
	return r.restoreAgentRevision(revisionID, nil)
}

func (r *AssetsRepo) RestoreAgentRevisionForSnapshot(agent domain.AgentDefinition, revisionID string) (domain.AgentDefinition, error) {
	return r.restoreAgentRevision(revisionID, &agent)
}

func (r *AssetsRepo) restoreAgentRevision(revisionID string, expected *domain.AgentDefinition) (domain.AgentDefinition, error) {
	key, ok := assetRoleHistoryKey(revisionID)
	if !ok || expected != nil && key.id != expected.ID {
		return domain.AgentDefinition{}, apperr.New(apperr.NotFound, "revision not found")
	}
	var restored domain.AgentDefinition
	err := r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		row, err := assetRoleInMutation(tx, key.id)
		if err != nil {
			return err
		}
		if expected != nil && (row.Definition == nil || !sameAssetRoleSnapshot(*row.Definition, *expected)) {
			return assetstore.ErrChanged
		}
		if row.Definition == nil || !strings.HasPrefix(key.variant, assetRoleHistoryPrefix(row.Generation, row.Definition.ProjectID)) {
			return apperr.New(apperr.NotFound, "revision not found")
		}
		record, found, err := tx.read(key)
		if err != nil {
			return err
		}
		if !found {
			return apperr.New(apperr.NotFound, "revision not found")
		}
		_, prior, err := decodeAssetRoleRevision(record, row.Generation, row.Definition.ProjectID)
		if err != nil {
			return err
		}
		if row.Definition.Version == math.MaxInt {
			return errAssetCatalogInvalid
		}
		prior.Version = row.Definition.Version + 1
		restored, err = writeRoleInMutation(tx, row, prior, prior.Shared)
		return err
	})
	if err != nil {
		return domain.AgentDefinition{}, err
	}
	return restored, nil
}
