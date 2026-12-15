// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

var _ assetstore.ScopedMCP = (*AssetsRepo)(nil)

var mcpFileLimits = assetFileLimits{domain.MCPFileMaxBytes, domain.MCPTotalMaxBytes, domain.MCPMaxFileCount}

func mcpAssetKey(id string) string {
	return strings.ToLower(id)
}

func mcpDefinition(doc assetDoc) (domain.MCPServerDefinition, error) {
	server, err := assetPayload[domain.MCPServerDefinition](doc)
	if err != nil || mcpAssetKey(server.ID) != doc.ID {
		return domain.MCPServerDefinition{}, errors.New("invalid persisted MCP definition")
	}
	server.Scope = strings.TrimSpace(server.Scope)
	if len(doc.Files) > 0 {
		server.FileRefs = make([]domain.MCPFileRef, 0, len(doc.Files))
		for _, ref := range doc.Files {
			server.FileRefs = append(server.FileRefs, domain.MCPFileRef(ref.metadata()))
		}
	}
	return server, nil
}

func (r *AssetsRepo) MCPServers() []domain.MCPServerDefinition {
	return listAssets(r.db.Collection(executionMCPServers), mcpDefinition)
}

func (r *AssetsRepo) MCPServer(id string) (domain.MCPServerDefinition, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	doc, err := readAssetDoc(ctx, r.db.Collection(executionMCPServers), mcpAssetKey(id), false)
	if err != nil {
		return domain.MCPServerDefinition{}, false
	}
	server, err := mcpDefinition(doc)
	return server, err == nil
}

func sameMCPScope(current, previous domain.MCPServerDefinition) bool {
	return current.ID == previous.ID && current.Scope == previous.Scope && current.ProjectID == previous.ProjectID &&
		current.OwnerUserID == previous.OwnerUserID && current.MarketID == previous.MarketID
}

func writeMCPDoc(ctx context.Context, collection *mongo.Collection, doc assetDoc, value domain.MCPServerDefinition, previousTime time.Time) (domain.MCPServerDefinition, error) {
	value.Scope = strings.TrimSpace(value.Scope)
	value.FileRefs = nil
	value.UpdatedAt = laterAssetTime(previousTime)
	if err := domain.ValidateMCPServer(value); err != nil {
		return domain.MCPServerDefinition{}, err
	}
	if err := writeAssetDoc(ctx, collection, doc, mcpAssetKey(value.ID), value); err != nil {
		return domain.MCPServerDefinition{}, err
	}
	for _, ref := range doc.Files {
		value.FileRefs = append(value.FileRefs, domain.MCPFileRef(ref.metadata()))
	}
	return value, nil
}

func (r *AssetsRepo) SaveMCPServers(changes ...assetstore.MCPServerChange) ([]domain.MCPServerDefinition, error) {
	seen := make(map[string]bool, len(changes))
	for _, change := range changes {
		key := mcpAssetKey(change.Definition.ID)
		if seen[key] {
			return nil, assetstore.ErrMCPImportDuplicateID
		}
		seen[key] = true
	}
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) ([]domain.MCPServerDefinition, error) {
		saved := make([]domain.MCPServerDefinition, 0, len(changes))
		for _, change := range changes {
			server, err := r.saveMCPServer(ctx, change)
			if err != nil {
				return nil, err
			}
			saved = append(saved, server)
		}
		return saved, nil
	})
}

func (r *AssetsRepo) saveMCPServer(ctx context.Context, change assetstore.MCPServerChange) (domain.MCPServerDefinition, error) {
	next := change.Definition
	next.Scope = strings.TrimSpace(next.Scope)
	next.Headers, next.Environment = maps.Clone(next.Headers), maps.Clone(next.Environment)
	collection := r.db.Collection(executionMCPServers)
	doc, err := readAssetDoc(ctx, collection, mcpAssetKey(next.ID), true)
	var current, secretSource domain.MCPServerDefinition
	switch {
	case errors.Is(err, mongo.ErrNoDocuments):
		if change.Previous.ID != "" {
			return current, assetstore.ErrMCPServerChanged
		}
	case err != nil:
		return current, err
	default:
		current, err = mcpDefinition(doc)
		if err != nil {
			return current, err
		}
		if !sameMCPScope(current, change.Previous) {
			return current, assetstore.ErrMCPServerChanged
		}
		next.ID = current.ID
		if sameMCPScope(current, next) {
			secretSource = current
		}
	}
	domain.RestoreMaskedMCPSecrets(&next, secretSource)
	return writeMCPDoc(ctx, collection, doc, next, current.UpdatedAt)
}

type mcpChange func(context.Context, assetDoc, domain.MCPServerDefinition) error

func (r *AssetsRepo) updateMCPInTx(ctx context.Context, id string, previous *domain.MCPServerDefinition, change mcpChange) error {
	doc, err := readAssetDoc(ctx, r.db.Collection(executionMCPServers), mcpAssetKey(id), true)
	if errors.Is(err, mongo.ErrNoDocuments) {
		if previous != nil {
			return assetstore.ErrMCPServerChanged
		}
		return errors.New("MCP not found")
	}
	if err != nil {
		return err
	}
	server, err := mcpDefinition(doc)
	if err != nil {
		return err
	}
	if previous != nil && !sameMCPScope(server, *previous) {
		return assetstore.ErrMCPServerChanged
	}
	return change(ctx, doc, server)
}

func (r *AssetsRepo) DeleteMCPServer(id string) error {
	return r.deleteMCPServer(id, nil)
}

func (r *AssetsRepo) DeleteMCPServerForSnapshot(previous domain.MCPServerDefinition) error {
	return r.deleteMCPServer(previous.ID, &previous)
}

func (r *AssetsRepo) deleteMCPServer(id string, previous *domain.MCPServerDefinition) error {
	defer r.cleanUpAssetWrite(nil)
	return assetWrite(context.Background(), r, func(ctx context.Context) error {
		return r.updateMCPInTx(ctx, id, previous, func(ctx context.Context, doc assetDoc, current domain.MCPServerDefinition) error {
			if previous != nil && !current.UpdatedAt.Equal(previous.UpdatedAt) {
				return assetstore.ErrMCPServerChanged
			}
			return r.deleteAsset(ctx, executionMCPServers, doc)
		})
	})
}

func (r *AssetsRepo) PutMCPFiles(id string, files []assetstore.FileInput) error {
	return r.putMCPFiles(id, nil, files)
}

func (r *AssetsRepo) PutMCPFilesForSnapshot(previous domain.MCPServerDefinition, files []assetstore.FileInput) error {
	return r.putMCPFiles(previous.ID, &previous, files)
}

func (r *AssetsRepo) putMCPFiles(id string, previous *domain.MCPServerDefinition, files []assetstore.FileInput) error {
	return r.withStagedAssetFiles(files, mcpFileLimits, func(ctx context.Context, refs []assetFileRef) error {
		return r.updateMCPInTx(ctx, id, previous, func(ctx context.Context, doc assetDoc, server domain.MCPServerDefinition) error {
			if server.MarketID != "" {
				return assetstore.ErrMCPServerChanged
			}
			if err := r.retireAssetFiles(ctx, doc.Files); err != nil {
				return err
			}
			doc.Files = refs
			_, err := writeMCPDoc(ctx, r.db.Collection(executionMCPServers), doc, server, server.UpdatedAt)
			return err
		})
	})
}

func (r *AssetsRepo) DeleteMCPFile(id, path string) error {
	return r.deleteMCPFile(id, path, nil)
}

func (r *AssetsRepo) DeleteMCPFileForSnapshot(previous domain.MCPServerDefinition, path string) error {
	return r.deleteMCPFile(previous.ID, path, &previous)
}

func (r *AssetsRepo) deleteMCPFile(id, path string, previous *domain.MCPServerDefinition) error {
	if err := validateAssetPath(path); err != nil {
		return err
	}
	defer r.cleanUpAssetWrite(nil)
	return assetWrite(context.Background(), r, func(ctx context.Context) error {
		return r.updateMCPInTx(ctx, id, previous, func(ctx context.Context, doc assetDoc, server domain.MCPServerDefinition) error {
			if server.MarketID != "" {
				return assetstore.ErrMCPServerChanged
			}
			if err := r.detachAssetFile(ctx, &doc, path); err != nil {
				return err
			}
			_, err := writeMCPDoc(ctx, r.db.Collection(executionMCPServers), doc, server, server.UpdatedAt)
			return err
		})
	})
}

func (r *AssetsRepo) MCPFileContent(id, path string) ([]byte, bool) {
	return r.mcpFileContent(id, path, nil)
}

func (r *AssetsRepo) MCPFileContentForSnapshot(previous domain.MCPServerDefinition, path string) ([]byte, bool) {
	return r.mcpFileContent(previous.ID, path, &previous)
}

func (r *AssetsRepo) mcpFileContent(id, path string, previous *domain.MCPServerDefinition) ([]byte, bool) {
	if validateAssetPath(path) != nil {
		return nil, false
	}
	var matches func(assetDoc) bool
	if previous != nil {
		matches = func(doc assetDoc) bool {
			current, err := mcpDefinition(doc)
			return err == nil && current.MarketID == "" && sameMCPScope(current, *previous)
		}
	}
	files, err := r.assetContents(executionMCPServers, mcpAssetKey(id), matches, path)
	data, ok := files[path]
	return data, ok && err == nil
}

func (r *AssetsRepo) MCPFileContents(id string) map[string][]byte {
	files, _ := r.assetContents(executionMCPServers, mcpAssetKey(id), nil, "")
	return files
}

func (r *AssetsRepo) MCPFileContentsForSnapshot(previous domain.MCPServerDefinition) (map[string][]byte, error) {
	return r.assetContents(executionMCPServers, mcpAssetKey(previous.ID), func(doc assetDoc) bool {
		current, err := mcpDefinition(doc)
		return err == nil && sameMCPScope(current, previous) && current.UpdatedAt.Equal(previous.UpdatedAt) &&
			slices.Equal(current.FileRefs, previous.FileRefs)
	}, "")
}
