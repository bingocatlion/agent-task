// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/json"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) putMemory(ctx context.Context, actor Actor, in MemoryInput) (Memory, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return Memory{}, err
	}
	ref, err := prepareMemoryWrite(actor, &in)
	if err != nil {
		return Memory{}, err
	}
	out, err := s.memories().PutRuntimeMemory(ctx, s.projectKey(ref.Project), actor.runtimeCredential, storage.RuntimeMemoryWrite{
		MemoryRef: ref, Body: in.Body, ExpectedVersion: in.ExpectedVersion, ClaimToken: in.ClaimToken, RequestID: in.RequestID,
	})
	return runtimeMemory(out), err
}

func (s *PostgresRuntime) getMemory(ctx context.Context, actor Actor, ref MemoryRef) (Memory, error) {
	ref, err := normalizeMemoryRef(actor, ref)
	if err != nil {
		return Memory{}, err
	}
	out, err := s.memories().ReadRuntimeMemory(ctx, s.projectKey(ref.Project), actor.runtimeCredential, ref)
	return runtimeMemory(out), err
}

func (s *PostgresRuntime) memoryHistory(ctx context.Context, actor Actor, in MemoryQuery) ([]Memory, error) {
	if in.Scope == "" {
		return nil, fault("VALIDATION", "Specify the memory scope and key.")
	}
	ref, err := normalizeMemoryRef(actor, memoryQueryRef(in))
	if err != nil {
		return nil, err
	}
	rows, err := s.memories().ListRuntimeMemoryHistory(ctx, s.projectKey(ref.Project), actor.runtimeCredential, ref, in.Text)
	if err != nil {
		return nil, err
	}
	out := make([]Memory, 0, len(rows))
	for _, row := range rows {
		out = append(out, runtimeMemory(row))
	}
	return out, nil
}

func (s *PostgresRuntime) deleteMemory(ctx context.Context, actor Actor, in MemoryDeleteInput) (MemoryDeletion, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return MemoryDeletion{}, err
	}
	ref, err := normalizeMemoryRef(actor, in.MemoryRef)
	if err != nil {
		return MemoryDeletion{}, err
	}
	in.MemoryRef = ref
	raw, err := json.Marshal(in)
	if err != nil {
		return MemoryDeletion{}, err
	}
	return s.memories().DeleteRuntimeMemory(ctx, s.projectKey(ref.Project), actor.runtimeCredential, storage.RuntimeMemoryDelete{
		MemoryRef: ref, ExpectedVersion: in.ExpectedVersion, RequestID: in.RequestID,
		ClaimToken: in.ClaimToken, LeaseGeneration: in.LeaseGeneration, InputSHA256: hash(string(raw)),
	})
}

func (s *PostgresRuntime) searchMemory(ctx context.Context, actor Actor, in MemoryQuery) ([]Memory, error) {
	if err := projectAccess(actor, in.Project); err != nil {
		return nil, err
	}
	if in.Scope == "file" && !actor.Owner {
		return nil, fault("FORBIDDEN", "Backup access requires the Owner.")
	}
	filter := storage.MemoryCatalogFilter{Scope: in.Scope, TaskID: in.TaskID, Key: in.Key, IncludeFiles: in.Scope == "file"}
	const maxResults = 100
	term := strings.ToLower(in.Text)
	filter.SearchText = term
	if term == "" {
		filter.Limit = maxResults
	}
	out := []Memory{}
	err := s.memoryReader().WalkRuntimeMemoryCatalog(ctx, s.projectKey(in.Project), actor.runtimeCredential, filter, func(row storage.RuntimeMemoryRecord) (bool, error) {
		if strings.Contains(strings.ToLower(row.Body), term) {
			out = append(out, runtimeMemory(row))
		}
		return len(out) < maxResults, nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *PostgresRuntime) listMemory(ctx context.Context, actor Actor, query MemoryCatalogQuery) (MemoryPage, error) {
	return listMemoryPage(ctx, actor, query, s.tenant, s.walkMemoryCatalog)
}

func (s *PostgresRuntime) exportMemory(ctx context.Context, actor Actor, in MemoryExportInput) (MemoryExport, error) {
	return exportMemoryPage(ctx, actor, in, s.tenant, s.walkMemoryCatalog)
}

func (s *PostgresRuntime) walkMemoryCatalog(ctx context.Context, actor Actor, c memoryCatalog, visit memoryCatalogVisitor) error {
	filter := storage.MemoryCatalogFilter{Scope: c.Scope, TaskID: c.TaskID, KeyPrefix: c.KeyPrefix, UpdatedAfter: c.UpdatedAfter, Limit: c.Limit + 1, IncludeFiles: c.includeFiles}
	if c.hasStart {
		filter.After = &c.start
	}
	return s.memoryReader().WalkRuntimeMemoryCatalog(ctx, s.projectKey(c.Project), actor.runtimeCredential, filter, func(row storage.RuntimeMemoryRecord) (bool, error) {
		return visit(memoryListItem(row, c.fullBody))
	})
}

func (s *PostgresRuntime) rebuildMemorySearch(ctx context.Context, actor Actor, in MemorySearchRebuild) (MemorySearchIndexReport, error) {
	if err := ownerOnly(actor); err != nil {
		return MemorySearchIndexReport{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return MemorySearchIndexReport{}, err
	}
	key := s.projectKey(in.Project)
	if in.RequestID == "" {
		return s.memorySearchIndex().RebuildRuntimeMemorySearch(ctx, key, actor.runtimeCredential)
	}
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return MemorySearchIndexReport{}, err
	}
	backend, ok := s.schema.(storage.RuntimeMemorySearchRebuildReceipts)
	if !ok {
		return MemorySearchIndexReport{}, fault("VALIDATION", "This storage adapter requires an unkeyed search index rebuild.")
	}
	return backend.RebuildRuntimeMemorySearchWithReceipt(ctx, key, actor.runtimeCredential, in.RequestID)
}
