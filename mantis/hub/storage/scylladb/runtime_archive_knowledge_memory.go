// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

type archivedMemoryDeletion struct {
	storage.MemoryDeletion
	Actor string
}

func archiveMemoryCoordinate(coordinate string) storage.MemoryRef {
	parts := strings.SplitN(coordinate, "/", 5)
	if len(parts) != 5 {
		return storage.MemoryRef{}
	}
	return storage.MemoryRef{Project: parts[0], Scope: parts[1], TaskID: parts[2], Owner: parts[3], Key: parts[4]}
}

func (k *archivedKnowledge) addArchivedMemory(family, key string, body []byte) error {
	switch family {
	case "memory-head":
		ref := archiveMemoryCoordinate(key)
		head, err := decodeArchiveValue[runtimeMemoryHead](body)
		if err != nil || !k.validMemory(ref) || !validStoredMemoryHead(head) || !k.validActor(head.Author) {
			return ErrNodeIntegrity
		}
		k.memoryHeads[ref] = head
	case "memory-file-pruned":
		ref := archiveMemoryCoordinate(key)
		ranges, err := decodeArchiveValue[[]memoryVersionRange](body)
		if err != nil || ref.Scope != "file" || !k.validMemory(ref) || len(ranges) == 0 {
			return ErrNodeIntegrity
		}
		k.pruned[ref] = ranges
	case "memory-revision":
		row, err := decodeArchiveValue[runtimeMemoryRevision](body)
		ref := row.Ref
		if err != nil || ref.Version <= 0 || !k.validMemory(ref) || !k.validActor(row.Author) ||
			!validStoredMemoryRevision(row, ref) || (row.Size == 0 && ref.Scope != "file") || memoryRevisionKey(ref) != family+"/"+key {
			return ErrNodeIntegrity
		}
		k.memories[ref] = row
	case "memory-file-pin":
		ref, err := decodeArchiveValue[storage.MemoryRef](body)
		if err != nil || ref.Version <= 0 || ref.Scope != "file" || !k.validMemory(ref) || memoryFilePinKey(ref) != family+"/"+key {
			return ErrNodeIntegrity
		}
		k.pins = append(k.pins, ref)
	case "memory-file-conflict":
		project, id, _ := strings.Cut(key, "/")
		scope := storage.ProjectKey{Tenant: k.tenant, Project: project}
		row, err := decodeArchiveValue[runtimeMemoryFileConflict](body)
		if err != nil || k.projects[project] == nil || !row.matches(scope, id) || !k.validActor(row.CreatedBy) ||
			(row.ResolvedBy != "" && !k.validActor(row.ResolvedBy)) {
			return ErrNodeIntegrity
		}
		if k.conflicts[scope] == nil {
			k.conflicts[scope] = make(map[string]runtimeMemoryFileConflict)
		}
		k.conflicts[scope][id] = row
	case "memory-file-conflicts":
		ids, err := decodeArchiveValue[[]string](body)
		if err != nil || k.projects[key] == nil || !slices.IsSorted(ids) {
			return ErrNodeIntegrity
		}
		k.pending[key] = ids
	default:
		return ErrNodeIntegrity
	}
	return nil
}

func (k archivedKnowledge) finishMemories(ctx context.Context, out *storage.RuntimeArchive) error {
	for ref, spans := range k.pruned {
		head, exists := k.memoryHeads[ref]
		head.Pruned = spans
		if !exists || !validStoredMemoryHead(head) {
			return ErrNodeIntegrity
		}
		k.memoryHeads[ref] = head
	}

	tables, counts, err := k.archiveMemoryRevisions(ctx)
	if err != nil {
		return err
	}
	conflicts, err := k.archiveFileConflicts(ctx)
	if err != nil {
		return err
	}
	pins := make([]archivedMemoryRow, 0, len(k.pins))
	for _, ref := range k.pins {
		if _, exists := k.memories[ref]; !exists {
			return ErrNodeIntegrity
		}
		pins = append(pins, archiveMemoryValues(k.tenant, ref.Project, ref.Key, ref.Version))
	}
	out.MemoryTables = append(tables, scyllaKnowledgeTable("memory_file_conflicts",
		"tenant_id project_id id machine logical_path base_version bound_base_version observed_version incoming_body incoming_digest created_by created_at resolution resolved_version resolved_by resolved_at", conflicts),
		scyllaKnowledgeTable("memory_file_pins", "tenant_id project_id memory_key version", pins))
	out.MemoryTables = slices.DeleteFunc(out.MemoryTables, func(table storage.CutoverTable) bool { return table.Open == nil })
	out.Knowledge.MemoryVersions = len(k.memories)
	out.Knowledge.Tombstones = counts
	out.Knowledge.FilePins = len(pins)
	out.Knowledge.FileConflicts = len(conflicts)
	return nil
}

func (k archivedKnowledge) archiveMemoryRevisions(ctx context.Context) ([]storage.CutoverTable, int, error) {
	counts := make(map[storage.MemoryRef]int)
	refs := slices.Collect(maps.Keys(k.memories))
	slices.SortFunc(refs, func(a, b storage.MemoryRef) int {
		return strings.Compare(memoryRevisionKey(a), memoryRevisionKey(b))
	})
	var versions []archivedMemoryRow
	for _, ref := range refs {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		row := k.memories[ref]
		base := absoluteMemoryRef(ref)
		head, exists := k.memoryHeads[base]
		if !exists || ref.Version > head.Version || head.prunedRange(ref.Version) != nil ||
			(ref.Version == head.Version && row.Author != head.Author) {
			return nil, 0, ErrNodeIntegrity
		}
		counts[base]++
		open := func() ([]byte, error) { return k.open(ref.Project, memoryRevisionKey(ref), row.Envelope, row.Size) }
		content, err := open()
		valid := utf8.Valid(content) && bytes.IndexByte(content, 0) < 0
		clear(content)
		if err != nil {
			return nil, 0, err
		}
		if !valid {
			return nil, 0, ErrNodeIntegrity
		}
		versions = append(versions, func() ([]any, error) {
			content, err := open()
			if err != nil {
				return nil, err
			}
			return []any{k.tenant, ref.Project, ref.Scope, ref.TaskID, ref.Owner, ref.Key, ref.Version, content, row.Size, row.Author, row.Created}, nil
		})
	}
	var tombstones []archivedMemoryRow
	for base, head := range k.memoryHeads {
		if counts[base] != head.retainedVersions() {
			return nil, 0, ErrNodeIntegrity
		}
		if head.Retired == 0 {
			continue
		}
		retired := base
		retired.Version = head.Retired
		deletion, exists := k.deletions[retired]
		if !exists {
			return nil, 0, ErrNodeIntegrity
		}
		tombstones = append(tombstones, archiveMemoryValues(k.tenant, base.Project, base.Scope, base.TaskID, base.Owner, base.Key,
			retired.Version, deletion.Actor, deletion.DeletedAt))
	}
	for ref := range k.deletions {
		head := k.memoryHeads[absoluteMemoryRef(ref)]
		if ref.Version > head.Retired {
			return nil, 0, ErrNodeIntegrity
		}
	}
	return []storage.CutoverTable{
		scyllaKnowledgeTable("memory_entries", "tenant_id project_id scope task_id owner_id memory_key version body body_size author created_at", versions),
		scyllaKnowledgeTable("memory_tombstones", "tenant_id project_id scope task_id owner_id memory_key through_version deleted_by deleted_at", tombstones),
	}, len(tombstones), nil
}

func (k archivedKnowledge) archiveFileConflicts(ctx context.Context) ([]archivedMemoryRow, error) {
	var rows []archivedMemoryRow
	for project := range k.projects {
		scope := storage.ProjectKey{Tenant: k.tenant, Project: project}
		items := k.conflicts[scope]
		var pending []string
		for _, id := range slices.Sorted(maps.Keys(items)) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			conflict := items[id]
			ref := conflict.File.Address()
			ref.Version = conflict.Base
			var bound, resolved, resolver, resolvedAt any
			if _, exists := k.memories[ref]; exists {
				bound = ref.Version
			} else if conflict.Base != 0 && k.memoryHeads[absoluteMemoryRef(ref)].prunedRange(conflict.Base) == nil {
				return nil, ErrNodeIntegrity
			}
			ref.Version = conflict.Observed
			if _, exists := k.memories[ref]; !exists {
				return nil, ErrNodeIntegrity
			}
			if conflict.Resolution == "" {
				pending = append(pending, id)
			} else {
				ref.Version = conflict.Resolved
				if _, exists := k.memories[ref]; !exists {
					return nil, ErrNodeIntegrity
				}
				resolved, resolver, resolvedAt = conflict.Resolved, conflict.ResolvedBy, *conflict.ResolvedAt
			}
			open := func() ([]byte, error) {
				body, err := k.open(project, memoryFileConflictKey(project, id), conflict.Envelope, -1)
				if err == nil && (len(body) > 256*1024 || !utf8.Valid(body) || bytes.IndexByte(body, 0) >= 0 || contentRef(body) != conflict.Digest) {
					clear(body)
					return nil, ErrNodeIntegrity
				}
				return body, err
			}
			body, err := open()
			clear(body)
			if err != nil {
				return nil, err
			}
			rows = append(rows, func() ([]any, error) {
				body, err := open()
				if err != nil {
					return nil, err
				}
				return []any{k.tenant, project, id, conflict.File.Machine, conflict.File.LogicalPath, conflict.Base, bound,
					conflict.Observed, body, conflict.Digest, conflict.CreatedBy, conflict.CreatedAt, conflict.Resolution, resolved, resolver, resolvedAt}, nil
			})
		}
		if !slices.Equal(k.pending[project], pending) {
			return nil, ErrNodeIntegrity
		}
	}
	return rows, nil
}

type archivedMemoryRow func() ([]any, error)

func archiveMemoryValues(values ...any) archivedMemoryRow {
	return func() ([]any, error) { return slices.Clone(values), nil }
}

func scyllaKnowledgeTable(name, fields string, rows []archivedMemoryRow) storage.CutoverTable {
	table := storage.CutoverTable{Name: name, Relation: name, Columns: strings.Fields(fields)}
	if len(rows) != 0 {
		table.Open = func(ctx context.Context) (storage.CutoverRows, error) {
			return &archivedMemoryRows{ctx: ctx, rows: rows}, nil
		}
	}
	return table
}

type archivedMemoryRows struct {
	ctx  context.Context
	rows []archivedMemoryRow
	pos  int
}

func (r *archivedMemoryRows) Next() bool {
	if r.ctx.Err() != nil || r.pos == len(r.rows) {
		return false
	}
	r.pos++
	return true
}

func (r *archivedMemoryRows) Values() ([]any, error) { return r.rows[r.pos-1]() }
func (r *archivedMemoryRows) Err() error             { return r.ctx.Err() }
func (r *archivedMemoryRows) Close() error           { return nil }
