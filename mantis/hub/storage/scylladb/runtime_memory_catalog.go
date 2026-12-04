// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"slices"
	"strconv"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeMemoryCatalog = (*TenantStore)(nil)

const memoryCatalogBuckets = 64

type memoryCatalogEntry struct {
	Ref     storage.MemoryRef
	Created time.Time
}

func memoryCatalogKey(project string) string { return "memory-catalog/" + project }

func memoryCatalogBucketKey(project string, bucket int) string {
	return memoryCatalogKey(project) + "/" + strconv.Itoa(bucket)
}

func memoryCatalogBucket(ref storage.MemoryRef) int {
	return int(keyDigest(memoryCoordinate(ref))[0]) % memoryCatalogBuckets
}

func compareMemoryAddress(a, b storage.MemoryRef) int {
	return cmp.Or(cmp.Compare(a.TaskID, b.TaskID), cmp.Compare(a.Scope, b.Scope),
		cmp.Compare(a.Owner, b.Owner), cmp.Compare(a.Key, b.Key))
}

func compareMemoryCatalogEntries(a, b memoryCatalogEntry) int {
	return cmp.Or(cmp.Compare(b.Created.UnixMilli(), a.Created.UnixMilli()), compareMemoryAddress(a.Ref, b.Ref))
}

func readMemoryCatalogBucket(ctx context.Context, view Snapshot, project string, bucket int) ([]memoryCatalogEntry, error) {
	entries, found, err := record[[]memoryCatalogEntry](ctx, view, memoryCatalogBucketKey(project, bucket))
	if err != nil {
		return nil, err
	}
	if !found || len(entries) == 0 {
		return nil, ErrNodeIntegrity
	}
	key := storage.ProjectKey{Tenant: view.tenant, Project: project}
	for i, entry := range entries {
		if !validMemoryRef(key, entry.Ref) || entry.Ref.Version < 1 || entry.Created.IsZero() ||
			memoryCatalogBucket(entry.Ref) != bucket || (i > 0 && compareMemoryAddress(entries[i-1].Ref, entry.Ref) >= 0) {
			return nil, ErrNodeIntegrity
		}
	}
	return entries, nil
}

func readMemoryCatalog(ctx context.Context, view Snapshot, project runtimeProject) ([]memoryCatalogEntry, error) {
	if !project.MemoryCatalogReady {
		return readLegacyMemoryCatalog(ctx, view, project.ID)
	}
	mask, _, err := record[uint64](ctx, view, memoryCatalogKey(project.ID))
	if err != nil || mask == 0 {
		return nil, err
	}
	var keys []string
	for bucket := range memoryCatalogBuckets {
		if mask&(uint64(1)<<bucket) != 0 {
			keys = append(keys, memoryCatalogBucketKey(project.ID, bucket))
		}
	}
	if err := view.prefetchKeys(ctx, keys); err != nil {
		return nil, err
	}
	var entries []memoryCatalogEntry
	for bucket := range memoryCatalogBuckets {
		if mask&(uint64(1)<<bucket) == 0 {
			continue
		}
		part, err := readMemoryCatalogBucket(ctx, view, project.ID, bucket)
		if err != nil {
			return nil, err
		}
		entries = append(entries, part...)
	}
	return entries, nil
}

// readLegacyMemoryCatalog recovers heads written before this derived directory existed.
func readLegacyMemoryCatalog(ctx context.Context, view Snapshot, project string) ([]memoryCatalogEntry, error) {
	var entries []memoryCatalogEntry
	prefix := "memory-head/" + project + "/"
	err := walkReachableNodes(ctx, view.head.root, view.readNodeBody, func(_ string, node treeNode, _ []byte) error {
		address, ok := strings.CutPrefix(node.Key, prefix)
		if !ok {
			return nil
		}
		fields := strings.SplitN(address, "/", 4)
		if len(fields) != 4 {
			return ErrNodeIntegrity
		}
		ref := storage.MemoryRef{Project: project, Scope: fields[0], TaskID: fields[1], Owner: fields[2], Key: fields[3]}
		if !validMemoryRef(storage.ProjectKey{Tenant: view.tenant, Project: project}, ref) {
			return ErrNodeIntegrity
		}
		head, err := decodeArchiveValue[runtimeMemoryHead](node.Value)
		if err != nil || !validStoredMemoryHead(head) {
			return ErrNodeIntegrity
		}
		if head.Version == head.Retired {
			return nil
		}
		ref.Version = head.Version
		row, err := loadMemoryRevision(ctx, view, ref, head)
		if err != nil {
			return err
		}
		entries = append(entries, memoryCatalogEntry{Ref: ref, Created: row.Created})
		return nil
	})
	return entries, err
}

func editMemoryCatalog(entries []memoryCatalogEntry, entry memoryCatalogEntry, remove bool) ([]memoryCatalogEntry, error) {
	pos, found := slices.BinarySearchFunc(entries, entry.Ref, func(a memoryCatalogEntry, b storage.MemoryRef) int {
		return compareMemoryAddress(a.Ref, b)
	})
	if remove {
		if !found {
			return nil, ErrNodeIntegrity
		}
		return slices.Delete(entries, pos, pos+1), nil
	}
	if found {
		entries[pos] = entry
		return entries, nil
	}
	return slices.Insert(entries, pos, entry), nil
}

func (tx *runtimeMutation) updateMemoryCatalog(ctx context.Context, project *runtimeProject, entry memoryCatalogEntry, remove bool) error {
	if !project.MemoryCatalogReady {
		entries, err := readLegacyMemoryCatalog(ctx, tx.snapshot, project.ID)
		if err != nil {
			return err
		}
		slices.SortFunc(entries, func(a, b memoryCatalogEntry) int { return compareMemoryAddress(a.Ref, b.Ref) })
		entries, err = editMemoryCatalog(entries, entry, remove)
		if err != nil {
			return err
		}
		return tx.replaceMemoryCatalog(ctx, project, entries)
	}
	mask, _, err := record[uint64](ctx, tx.snapshot, memoryCatalogKey(project.ID))
	if err != nil {
		return err
	}
	bucket := memoryCatalogBucket(entry.Ref)
	bit := uint64(1) << bucket
	var entries []memoryCatalogEntry
	if mask&bit != 0 {
		entries, err = readMemoryCatalogBucket(ctx, tx.snapshot, project.ID, bucket)
		if err != nil {
			return err
		}
	}
	entries, err = editMemoryCatalog(entries, entry, remove)
	if err != nil {
		return err
	}
	key := memoryCatalogBucketKey(project.ID, bucket)
	nextMask := mask | bit
	if len(entries) == 0 {
		tx.changes = append(tx.changes, Mutation{Key: key, Delete: true})
		nextMask = mask &^ bit
	} else if err := tx.put(key, entries); err != nil {
		return err
	}
	if nextMask != mask {
		return tx.put(memoryCatalogKey(project.ID), nextMask)
	}
	return nil
}

func (tx *runtimeMutation) replaceMemoryCatalog(ctx context.Context, project *runtimeProject, entries []memoryCatalogEntry) error {
	oldMask, _, err := record[uint64](ctx, tx.snapshot, memoryCatalogKey(project.ID))
	if err != nil {
		return err
	}
	var buckets [memoryCatalogBuckets][]memoryCatalogEntry
	for _, entry := range entries {
		bucket := memoryCatalogBucket(entry.Ref)
		buckets[bucket] = append(buckets[bucket], entry)
	}
	var mask uint64
	for bucket, entries := range buckets {
		bit := uint64(1) << bucket
		key := memoryCatalogBucketKey(project.ID, bucket)
		if len(entries) == 0 {
			if oldMask&bit != 0 {
				tx.changes = append(tx.changes, Mutation{Key: key, Delete: true})
			}
			continue
		}
		slices.SortFunc(entries, func(a, b memoryCatalogEntry) int { return compareMemoryAddress(a.Ref, b.Ref) })
		if err := tx.put(key, entries); err != nil {
			return err
		}
		mask |= bit
	}
	if err := tx.put(memoryCatalogKey(project.ID), mask); err != nil {
		return err
	}
	project.MemoryCatalogReady = true
	return nil
}

func validMemoryCatalogFilter(key storage.ProjectKey, filter storage.MemoryCatalogFilter) bool {
	if !validProject(key) || filter.Limit < 0 || (filter.TaskID != "" &&
		(!storage.ValidRuntimeIdentifier(filter.TaskID) || (filter.Scope != "" && filter.Scope != "task"))) ||
		(filter.Key != "" && !storage.ValidMemoryKey(filter.Key)) ||
		(filter.KeyPrefix != "" && !storage.ValidMemoryKey(strings.TrimSuffix(filter.KeyPrefix, "/"))) {
		return false
	}
	switch filter.Scope {
	case "", "project", "task", "agent", "file":
	default:
		return false
	}
	if a := filter.After; a != nil {
		return validMemoryRef(key, storage.MemoryRef{Project: key.Project, Scope: a.Scope, TaskID: a.Task, Owner: a.Owner, Key: a.Key})
	}
	return true
}

func memoryCatalogVisible(actor storage.RuntimeActor, filter storage.MemoryCatalogFilter, entry memoryCatalogEntry) bool {
	ref := entry.Ref
	if (ref.Scope == "file" && !filter.IncludeFiles) || requireMemoryScope(actor, ref) != nil ||
		(filter.Scope != "" && filter.Scope != ref.Scope) || (filter.TaskID != "" && filter.TaskID != ref.TaskID) ||
		(filter.Key != "" && filter.Key != ref.Key) || !strings.HasPrefix(ref.Key, filter.KeyPrefix) ||
		(filter.UpdatedAfter != nil && entry.Created.UnixMilli() <= filter.UpdatedAfter.UnixMilli()) {
		return false
	}
	if a := filter.After; a != nil {
		anchor := memoryCatalogEntry{Ref: storage.MemoryRef{Scope: a.Scope, TaskID: a.Task, Owner: a.Owner, Key: a.Key}, Created: time.UnixMilli(a.Time)}
		return compareMemoryCatalogEntries(entry, anchor) > 0
	}
	return true
}

func (s *TenantStore) WalkRuntimeMemoryCatalog(ctx context.Context, key storage.ProjectKey, bearer string, filter storage.MemoryCatalogFilter,
	visit func(storage.RuntimeMemoryRecord) (bool, error)) (resultErr error) {
	if visit == nil || !validMemoryCatalogFilter(key, filter) {
		return runtimeFault("VALIDATION", "Supply a valid memory catalog filter.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	view, err := s.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		return err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	actor, _, err := runtimeActor(ctx, view, key.Project, bearer)
	if err != nil {
		return err
	}
	if !actor.Owner && (filter.IncludeFiles || filter.Scope == "file") {
		return runtimeFault("FORBIDDEN", "Backup access requires the Owner.")
	}
	project, err := projectRecord(ctx, view, key.Project)
	if err != nil {
		return err
	}
	if err := s.requireKnowledgeKeys(); err != nil {
		return err
	}
	view.verifiedNodes = make(map[string]treeNode)
	entries, err := readMemoryCatalog(ctx, view, project)
	if err != nil {
		return err
	}
	entries = slices.DeleteFunc(entries, func(entry memoryCatalogEntry) bool { return !memoryCatalogVisible(actor, filter, entry) })
	slices.SortFunc(entries, compareMemoryCatalogEntries)
	return s.walkVisibleMemory(ctx, view, key, entries, filter, visit)
}

func (s *TenantStore) walkVisibleMemory(ctx context.Context, view Snapshot, key storage.ProjectKey, entries []memoryCatalogEntry,
	filter storage.MemoryCatalogFilter, visit func(storage.RuntimeMemoryRecord) (bool, error)) error {
	query, err := s.prepareMemorySearch(key, filter.SearchText)
	if err != nil {
		return err
	}
	count := 0
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		match, err := query.candidate(ctx, view, entry.Ref)
		if err != nil {
			return err
		}
		if !match {
			continue
		}
		row, err := s.readCatalogMemory(ctx, view, entry)
		if err != nil {
			return err
		}
		if query.text != "" && !strings.Contains(strings.ToLower(row.Body), query.text) {
			continue
		}
		more, err := visit(row)
		count++
		if err != nil || !more || (filter.Limit > 0 && count >= filter.Limit) {
			return err
		}
	}
	return nil
}

func (s *TenantStore) readCatalogMemory(ctx context.Context, view Snapshot, entry memoryCatalogEntry) (storage.RuntimeMemoryRecord, error) {
	head, err := readMemoryHead(ctx, view, entry.Ref)
	if err != nil {
		return storage.RuntimeMemoryRecord{}, err
	}
	if entry.Ref.Version != head.Version || head.Version <= head.Retired {
		return storage.RuntimeMemoryRecord{}, ErrNodeIntegrity
	}
	row, err := s.readMemoryRevision(ctx, view, entry.Ref, head)
	if err == nil && !row.Created.Equal(entry.Created) {
		err = ErrNodeIntegrity
	}
	return row, err
}
