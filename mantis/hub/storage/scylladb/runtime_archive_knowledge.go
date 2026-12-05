// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func archiveKnowledgeFamily(family, coordinate string) bool {
	switch family {
	case "document", "document-heads", "memory-head", "memory-revision", "memory-file-conflict", "memory-file-conflicts", "memory-file-pin", "memory-file-pruned":
		return true
	case "receipt":
		kind, _, _ := strings.Cut(coordinate, "/")
		switch kind {
		case storage.DocumentWriteKind, storage.MemoryWriteKind, "memory-delete", "memory-file-sync", "memory-file-resolve", storage.MemoryFilePinKind, storage.MemoryFileRetentionKind, storage.MemorySearchRebuildKind, storage.KnowledgeRetentionKind:
			return true
		}
	}
	return false
}

type archivedKnowledge struct {
	tenant   string
	keys     *storage.ContentKeyring
	projects map[string]*archiveProject
	agents   map[string]bool

	documents     map[storage.DocumentRef]runtimeDocumentRevision
	documentHeads map[storage.DocumentScope][]storage.DocumentMeta
	memories      map[storage.MemoryRef]runtimeMemoryRevision
	memoryHeads   map[storage.MemoryRef]runtimeMemoryHead
	pruned        map[storage.MemoryRef][]memoryVersionRange
	pins          []storage.MemoryRef
	conflicts     map[storage.ProjectKey]map[string]runtimeMemoryFileConflict
	pending       map[string][]string
	deletions     map[storage.MemoryRef]archivedMemoryDeletion
	receipts      []storage.RuntimeArchiveEncryptedReceipt
}

func projectArchiveKnowledge(ctx context.Context, out *storage.RuntimeArchive, records map[string][]byte,
	projects map[string]*archiveProject, keys *storage.ContentKeyring,
) error {
	if len(records) == 0 {
		return nil
	}
	k := archivedKnowledge{tenant: out.Tenant, keys: keys, projects: projects, agents: make(map[string]bool),
		documents: make(map[storage.DocumentRef]runtimeDocumentRevision), documentHeads: make(map[storage.DocumentScope][]storage.DocumentMeta),
		memories: make(map[storage.MemoryRef]runtimeMemoryRevision), memoryHeads: make(map[storage.MemoryRef]runtimeMemoryHead),
		pruned: make(map[storage.MemoryRef][]memoryVersionRange), conflicts: make(map[storage.ProjectKey]map[string]runtimeMemoryFileConflict),
		pending: make(map[string][]string), deletions: make(map[storage.MemoryRef]archivedMemoryDeletion)}
	for _, agent := range out.Authority.Agents {
		k.agents[agent.ID] = true
	}
	for _, coordinate := range slices.Sorted(maps.Keys(records)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		body := records[coordinate]
		family, key, _ := strings.Cut(coordinate, "/")
		switch family {
		case "receipt":
			// Read receipts after the referenced records have been collected.
		case "document", "document-heads":
			if err := k.addDocumentRecord(family, key, body); err != nil {
				return err
			}
		default:
			if err := k.addArchivedMemory(family, key, body); err != nil {
				return err
			}
		}
	}
	for _, coordinate := range slices.Sorted(maps.Keys(records)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if key, ok := strings.CutPrefix(coordinate, "receipt/"); ok {
			if err := k.addKnowledgeReceipt(key, records[coordinate]); err != nil {
				return err
			}
		}
	}
	if err := k.finishDocuments(ctx, out); err != nil {
		return err
	}
	if err := k.finishMemories(ctx, out); err != nil {
		return err
	}
	out.KnowledgeReceipts = k.receipts
	out.Knowledge.Receipts = len(k.receipts)
	return nil
}

func (k archivedKnowledge) open(project, coordinate string, envelope []byte, size int) ([]byte, error) {
	body, err := k.keys.Open(k.tenant, project, []byte(coordinate), envelope)
	if err != nil {
		return nil, err
	}
	if size >= 0 && len(body) != size {
		clear(body)
		return nil, ErrNodeIntegrity
	}
	return body, nil
}

func (k archivedKnowledge) validActor(id string) bool {
	return k.agents[id]
}

func absoluteMemoryRef(ref storage.MemoryRef) storage.MemoryRef {
	ref.Version = 0
	return ref
}

func (k archivedKnowledge) validMemory(ref storage.MemoryRef) bool {
	p := k.projects[ref.Project]
	if p == nil || !validMemoryRef(storage.ProjectKey{Tenant: k.tenant, Project: ref.Project}, ref) {
		return false
	}
	if ref.TaskID != "" {
		_, found := p.tasks[ref.TaskID]
		return found
	}
	return ref.Owner == "" || k.agents[ref.Owner]
}
