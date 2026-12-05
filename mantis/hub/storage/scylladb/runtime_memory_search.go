// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"slices"
	"strings"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

type memorySearchProjection struct {
	Version       int
	KeyID, KeyTag string
	Complete      bool
	Terms         [][]byte `json:",omitempty"`
}

type memorySearchQuery struct {
	text          string
	keyID, keyTag string
	terms         [][]byte
}

func searchableMemory(scope string) bool { return scope == "project" || scope == "task" }

func memorySearchKey(ref storage.MemoryRef) string { return "memory-search/" + memoryCoordinate(ref) }

func memorySearchProjectionFor(secret []byte, id, tag, body string, version int) memorySearchProjection {
	terms, complete := storage.MemorySearchTrigrams(secret, body)
	slices.SortFunc(terms, bytes.Compare)
	return memorySearchProjection{Version: version, KeyID: id, KeyTag: tag, Complete: complete, Terms: terms}
}

func (s *TenantStore) publishMemorySearch(tx *runtimeMutation, ref storage.MemoryRef, body string) error {
	if !searchableMemory(ref.Scope) {
		return nil
	}
	secret, err := s.contentKeys.MemorySearchKey(tx.snapshot.tenant, ref.Project)
	if err != nil {
		return err
	}
	defer clear(secret)
	projection := memorySearchProjectionFor(secret, s.contentKeys.ActiveID(), contentRef(secret), body, ref.Version)
	return tx.put(memorySearchKey(ref), projection)
}

func (s *TenantStore) prepareMemorySearch(key storage.ProjectKey, text string) (memorySearchQuery, error) {
	query := memorySearchQuery{text: strings.ToLower(text)}
	if utf8.RuneCountInString(query.text) < 3 {
		return query, nil
	}
	secret, err := s.contentKeys.MemorySearchKey(key.Tenant, key.Project)
	if err != nil {
		return query, err
	}
	defer clear(secret)
	query.keyID, query.keyTag = s.contentKeys.ActiveID(), contentRef(secret)
	query.terms, _ = storage.MemorySearchTrigrams(secret, query.text)
	return query, nil
}

func (query memorySearchQuery) candidate(ctx context.Context, view Snapshot, ref storage.MemoryRef) (bool, error) {
	if len(query.terms) == 0 || !searchableMemory(ref.Scope) {
		return true, nil
	}
	projection, found, err := record[memorySearchProjection](ctx, view, memorySearchKey(ref))
	if err != nil {
		return false, err
	}
	if !found || !projection.Complete || projection.Version != ref.Version || projection.KeyID != query.keyID || projection.KeyTag != query.keyTag {
		return true, nil
	}
	for i, term := range projection.Terms {
		if len(term) != sha256.Size || (i > 0 && bytes.Compare(projection.Terms[i-1], term) >= 0) {
			return true, nil
		}
	}
	for _, term := range query.terms {
		if _, found := slices.BinarySearchFunc(projection.Terms, term, bytes.Compare); !found {
			return false, nil
		}
	}
	return true, nil
}

// RebuildRuntimeMemorySearch derives the directory and shared search entries from one verified root.
func (s *TenantStore) RebuildRuntimeMemorySearch(ctx context.Context, key storage.ProjectKey, bearer string) (storage.MemorySearchIndexReport, error) {
	return s.RebuildRuntimeMemorySearchWithReceipt(ctx, key, bearer, "")
}

func (s *TenantStore) RebuildRuntimeMemorySearchWithReceipt(ctx context.Context, key storage.ProjectKey, bearer, request string) (storage.MemorySearchIndexReport, error) {
	var empty storage.MemorySearchIndexReport
	if !validProject(key) {
		return empty, runtimeFault("VALIDATION", "A valid project is required.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	in := storage.MemorySearchRebuild{Project: key.Project, RequestID: request}
	out, err := runRuntimeReceiptCommand(ctx, s, key.Tenant, request, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.MemorySearchIndexReport, error) {
		project, err := ownerProject(ctx, tx.snapshot, key, bearer)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, receipts, func() (storage.MemorySearchIndexReport, error) {
			report, err := s.rebuildRuntimeMemorySearch(ctx, tx, &project)
			if err == nil && request != "" {
				err = tx.event(&project, storage.RuntimeProjectEvent{Actor: runtimeOwner,
					Kind: storage.MemorySearchRebuiltEvent, At: tx.snapshot.observedTime()})
			}
			if err != nil {
				return empty, err
			}
			return report, tx.put("project/"+project.ID, project)
		})
	})
	if request != "" {
		err = reconcileRequestMutation(request, err, "")
	}
	return out, err
}

func (s *TenantStore) rebuildRuntimeMemorySearch(ctx context.Context, tx *runtimeMutation, project *runtimeProject) (storage.MemorySearchIndexReport, error) {
	var empty storage.MemorySearchIndexReport
	if err := s.requireKnowledgeKeys(); err != nil {
		return empty, err
	}
	entries, err := readLegacyMemoryCatalog(ctx, tx.snapshot, project.ID)
	if err != nil {
		return empty, err
	}
	secret, err := s.contentKeys.MemorySearchKey(tx.snapshot.tenant, project.ID)
	if err != nil {
		return empty, err
	}
	defer clear(secret)
	active, tag := s.contentKeys.ActiveID(), contentRef(secret)
	report := storage.MemorySearchIndexReport{Project: project.ID, Generation: project.Cursor}
	for _, entry := range entries {
		if !searchableMemory(entry.Ref.Scope) {
			continue
		}
		row, err := s.readCatalogMemory(ctx, tx.snapshot, entry)
		if err != nil {
			return empty, err
		}
		projection := memorySearchProjectionFor(secret, active, tag, row.Body, row.Version)
		if err := tx.put(memorySearchKey(entry.Ref), projection); err != nil {
			return empty, err
		}
		if projection.Complete {
			report.Indexed++
		}
	}
	if err := tx.replaceMemoryCatalog(ctx, project, entries); err != nil {
		return empty, err
	}
	return report, nil
}
