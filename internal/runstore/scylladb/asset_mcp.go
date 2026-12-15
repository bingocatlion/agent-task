// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
)

var _ assetstore.ScopedMCP = (*AssetsRepo)(nil)

var mcpPackageLimits = packageAssetFileLimits{domain.MCPFileMaxBytes, domain.MCPTotalMaxBytes, domain.MCPMaxFileCount}

func mcpAssetKey(id string) assetCatalogKey {
	return assetCatalogKey{kind: assetKindMCP, id: strings.ToLower(id)}
}

func readMCPAsset(record assetCatalogRecord) (domain.MCPServerDefinition, []packageAssetFile, error) {
	var server domain.MCPServerDefinition
	if json.Unmarshal(record.payload, &server) != nil || mcpAssetKey(server.ID) != record.key || server.UpdatedAt.IsZero() {
		return server, nil, errors.New("invalid ScyllaDB execution MCP definition")
	}
	files, err := decodePackageAssetFiles(record.files, mcpPackageLimits)
	if err != nil {
		return server, nil, err
	}
	server.Scope = strings.TrimSpace(server.Scope)
	server.FileRefs = mcpPackageMetadata(files)
	return server, files, nil
}

func mcpPackageMetadata(files []packageAssetFile) []domain.MCPFileRef {
	var refs []domain.MCPFileRef
	for _, file := range files {
		refs = append(refs, domain.MCPFileRef(file.SkillFileRef))
	}
	return refs
}

func (r *AssetsRepo) MCPServers() []domain.MCPServerDefinition {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	records, err := r.listAssets(ctx, assetKindMCP, "")
	if err != nil {
		return nil
	}
	servers := make([]domain.MCPServerDefinition, 0, len(records))
	for _, record := range records {
		server, _, err := readMCPAsset(record)
		if err != nil {
			return nil
		}
		servers = append(servers, server)
	}
	return servers
}

func (r *AssetsRepo) MCPServer(id string) (domain.MCPServerDefinition, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	record, found, err := r.readAsset(ctx, mcpAssetKey(id))
	if err != nil || !found {
		return domain.MCPServerDefinition{}, false
	}
	server, _, err := readMCPAsset(record)
	return server, err == nil
}

func sameMCPAssetScope(current, previous domain.MCPServerDefinition) bool {
	return current.ID == previous.ID && current.Scope == previous.Scope && current.ProjectID == previous.ProjectID &&
		current.OwnerUserID == previous.OwnerUserID && current.MarketID == previous.MarketID
}

func sameMCPAssetSnapshot(current, previous domain.MCPServerDefinition) bool {
	return sameMCPAssetScope(current, previous) && current.UpdatedAt.Equal(previous.UpdatedAt) &&
		slices.Equal(current.FileRefs, previous.FileRefs)
}

func writeMCPAsset(tx *assetCatalogMutation, record assetCatalogRecord, server domain.MCPServerDefinition,
	files []packageAssetFile, previous time.Time,
) (domain.MCPServerDefinition, error) {
	server.Scope = strings.TrimSpace(server.Scope)
	server.FileRefs = nil
	server.UpdatedAt = laterTime(tx.head.now, previous.Add(time.Nanosecond))
	if !validAssetCatalogKey(mcpAssetKey(server.ID)) {
		return server, errors.New("invalid ScyllaDB execution MCP identity")
	}
	if err := domain.ValidateMCPServer(server); err != nil {
		return server, err
	}
	payload, err := json.Marshal(server)
	if err != nil {
		return server, err
	}
	record.files, err = encodePackageAssetFiles(files)
	if err != nil {
		return server, err
	}
	record.key, record.payload = mcpAssetKey(server.ID), payload
	tx.put(record)
	server.FileRefs = mcpPackageMetadata(files)
	return server, nil
}

func readMCPMutation(tx *assetCatalogMutation, id string) (assetCatalogRecord, domain.MCPServerDefinition,
	[]packageAssetFile, bool, error,
) {
	record, found, err := tx.read(mcpAssetKey(id))
	if err != nil || !found {
		return record, domain.MCPServerDefinition{}, nil, found, err
	}
	server, files, err := readMCPAsset(record)
	return record, server, files, true, err
}

func (r *AssetsRepo) SaveMCPServers(changes ...assetstore.MCPServerChange) ([]domain.MCPServerDefinition, error) {
	seen := make(map[assetCatalogKey]bool, len(changes))
	for _, change := range changes {
		key := mcpAssetKey(change.Definition.ID)
		if seen[key] {
			return nil, assetstore.ErrMCPImportDuplicateID
		}
		seen[key] = true
	}
	var saved []domain.MCPServerDefinition
	err := r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		saved = make([]domain.MCPServerDefinition, 0, len(changes))
		for _, change := range changes {
			next := change.Definition
			next.Scope = strings.TrimSpace(next.Scope)
			next.Headers, next.Environment = maps.Clone(next.Headers), maps.Clone(next.Environment)
			record, current, files, found, err := readMCPMutation(tx, next.ID)
			if err != nil {
				return err
			}
			if found && !sameMCPAssetScope(current, change.Previous) || !found && change.Previous.ID != "" {
				return assetstore.ErrMCPServerChanged
			}
			var secrets domain.MCPServerDefinition
			if found {
				next.ID = current.ID
				if sameMCPAssetScope(current, next) {
					secrets = current
				}
			}
			domain.RestoreMaskedMCPSecrets(&next, secrets)
			value, err := writeMCPAsset(tx, record, next, files, current.UpdatedAt)
			if err != nil {
				return err
			}
			saved = append(saved, value)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return saved, nil
}

func (r *AssetsRepo) DeleteMCPServer(id string) error {
	return r.deleteMCPServer(id, nil)
}

func (r *AssetsRepo) DeleteMCPServerForSnapshot(previous domain.MCPServerDefinition) error {
	return r.deleteMCPServer(previous.ID, &previous)
}

func (r *AssetsRepo) deleteMCPServer(id string, previous *domain.MCPServerDefinition) error {
	return r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		record, current, _, found, err := readMCPMutation(tx, id)
		if err != nil {
			return err
		}
		if previous != nil && (!found || !sameMCPAssetSnapshot(current, *previous)) {
			return assetstore.ErrMCPServerChanged
		}
		if !found {
			return errors.New("MCP not found")
		}
		tx.delete(record.key)
		return nil
	})
}

func (r *AssetsRepo) PutMCPFiles(id string, inputs []assetstore.FileInput) error {
	return r.putScopedMCPFiles(id, nil, inputs)
}

func (r *AssetsRepo) PutMCPFilesForSnapshot(previous domain.MCPServerDefinition, inputs []assetstore.FileInput) error {
	return r.putScopedMCPFiles(previous.ID, &previous, inputs)
}

func writableMCPFiles(current domain.MCPServerDefinition, found bool, previous *domain.MCPServerDefinition) error {
	if previous != nil && (!found || !sameMCPAssetSnapshot(current, *previous)) || current.MarketID != "" {
		return assetstore.ErrMCPServerChanged
	}
	if !found {
		return errors.New("MCP not found")
	}
	return nil
}

func (r *AssetsRepo) putScopedMCPFiles(id string, previous *domain.MCPServerDefinition, inputs []assetstore.FileInput) (err error) {
	if len(inputs) == 0 {
		return errors.New("no MCP files to store")
	}
	ctx, cancel := context.WithTimeout(context.Background(), packageAssetTimeout)
	defer cancel()
	record, found, err := r.readAsset(ctx, mcpAssetKey(id))
	if err != nil {
		return err
	}
	var current domain.MCPServerDefinition
	var prior []packageAssetFile
	if found {
		current, prior, err = readMCPAsset(record)
		if err != nil {
			return err
		}
	}
	if err := writableMCPFiles(current, found, previous); err != nil {
		return err
	}
	files, staged, err := r.stagePackageAssetFiles(ctx, inputs, prior, mcpPackageLimits)
	defer func() { r.discardPackageAssetStage(ctx, staged, err) }()
	if err != nil {
		return err
	}
	return r.mutateAssets(ctx, func(tx *assetCatalogMutation) error {
		currentRecord, current, _, found, err := readMCPMutation(tx, id)
		if err != nil {
			return err
		}
		if err := writableMCPFiles(current, found, previous); err != nil {
			return err
		}
		_, err = writeMCPAsset(tx, currentRecord, current, files, current.UpdatedAt)
		return err
	})
}

func (r *AssetsRepo) DeleteMCPFile(id, path string) error {
	return r.deleteScopedMCPFile(id, path, nil)
}

func (r *AssetsRepo) DeleteMCPFileForSnapshot(previous domain.MCPServerDefinition, path string) error {
	return r.deleteScopedMCPFile(previous.ID, path, &previous)
}

func (r *AssetsRepo) deleteScopedMCPFile(id, path string, previous *domain.MCPServerDefinition) error {
	if !validPackageAssetPath(path) {
		return errAssetPackageInvalid
	}
	return r.mutateAssets(context.Background(), func(tx *assetCatalogMutation) error {
		record, current, files, found, err := readMCPMutation(tx, id)
		if err != nil {
			return err
		}
		if err := writableMCPFiles(current, found, previous); err != nil {
			return err
		}
		files = slices.DeleteFunc(files, func(file packageAssetFile) bool { return file.Path == path })
		_, err = writeMCPAsset(tx, record, current, files, current.UpdatedAt)
		return err
	})
}

func (r *AssetsRepo) MCPFileContent(id, path string) ([]byte, bool) {
	return r.scopedMCPFileContent(id, path, nil)
}

func (r *AssetsRepo) MCPFileContentForSnapshot(previous domain.MCPServerDefinition, path string) ([]byte, bool) {
	return r.scopedMCPFileContent(previous.ID, path, &previous)
}

func (r *AssetsRepo) scopedMCPFileContent(id, path string, previous *domain.MCPServerDefinition) ([]byte, bool) {
	if !validPackageAssetPath(path) {
		return nil, false
	}
	files, err := r.mcpPackageContents(id, path, previous)
	data, found := files[path]
	return data, found && err == nil
}

func (r *AssetsRepo) MCPFileContents(id string) map[string][]byte {
	files, _ := r.mcpPackageContents(id, "", nil)
	return files
}

func (r *AssetsRepo) MCPFileContentsForSnapshot(previous domain.MCPServerDefinition) (map[string][]byte, error) {
	return r.mcpPackageContents(previous.ID, "", &previous)
}

func (r *AssetsRepo) mcpPackageContents(id, path string, previous *domain.MCPServerDefinition) (map[string][]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), packageAssetTimeout)
	defer cancel()
	record, found, err := r.readAsset(ctx, mcpAssetKey(id))
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, assetstore.ErrMCPServerChanged
	}
	current, files, err := readMCPAsset(record)
	if err != nil {
		return nil, err
	}
	if previous != nil && (!sameMCPAssetSnapshot(current, *previous) || path != "" && current.MarketID != "") {
		return nil, assetstore.ErrMCPServerChanged
	}
	return r.readPackageAssetFiles(ctx, files, path)
}
