// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeMemoryFileRetention = (*TenantStore)(nil)

func memoryFilePrunedKey(ref storage.MemoryRef) string {
	return "memory-file-pruned/" + memoryCoordinate(ref)
}

func memoryFilePinKey(ref storage.MemoryRef) string {
	return "memory-file-pin/" + strings.TrimPrefix(memoryRevisionKey(ref), "memory-revision/")
}

// PinRuntimeMemoryFile changes retention protection for callers without a request identifier.
func (s *TenantStore) PinRuntimeMemoryFile(ctx context.Context, key storage.ProjectKey, bearer string, file storage.MemoryFileRef, pinned bool) error {
	_, err := s.PinRuntimeMemoryFileWithReceipt(ctx, key, bearer, storage.MemoryFilePin{MemoryFileRef: file, Pinned: &pinned})
	return err
}

// PinRuntimeMemoryFileWithReceipt commits the protection and acknowledgment at the same tenant root.
func (s *TenantStore) PinRuntimeMemoryFileWithReceipt(ctx context.Context, key storage.ProjectKey, bearer string, in storage.MemoryFilePin) (storage.MemoryFilePin, error) {
	if !validRuntimeFile(key, in.MemoryFileRef) || in.Version == 0 {
		return storage.MemoryFilePin{}, runtimeFault("VALIDATION", "Supply a supported file path and an exact version.")
	}
	ref := in.Address()
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	out, err := runRuntimeReceiptCommand(ctx, s, key.Tenant, in.RequestID, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.MemoryFilePin, error) {
		held, err := s.authorizeFileMaintenance(ctx, tx, key, bearer)
		if err != nil {
			return storage.MemoryFilePin{}, err
		}
		return in.Record(ctx, receipts, func() error {
			if err := tx.setWorkspaceFilePin(ctx, ref, *in.Pinned); err != nil || in.RequestID == "" {
				return err
			}
			if err := tx.event(&held.project, storage.RuntimeProjectEvent{Actor: held.actor.ID,
				Kind: storage.MemoryFilePinEvent, Status: in.Status(), At: held.at}); err != nil {
				return err
			}
			return tx.put("project/"+held.project.ID, held.project)
		})
	})
	if in.RequestID != "" {
		return out, reconcileRequestMutation(in.RequestID, err, "")
	}
	return out, err
}

// setWorkspaceFilePin preserves the visibility and identity checks used by retention.
func (tx *runtimeMutation) setWorkspaceFilePin(ctx context.Context, ref storage.MemoryRef, pinned bool) error {
	coordinate := memoryFilePinKey(ref)
	prior, exists, err := record[storage.MemoryRef](ctx, tx.snapshot, coordinate)
	if err != nil {
		return err
	}
	if exists && prior != ref {
		return ErrNodeIntegrity
	}
	if !pinned {
		if exists {
			tx.changes = append(tx.changes, Mutation{Key: coordinate, Delete: true})
		}
		return nil
	}
	head, err := readMemoryHead(ctx, tx.snapshot, ref)
	if err != nil {
		return err
	}
	if ref.Version <= head.Retired || ref.Version > head.Version || head.prunedRange(ref.Version) != nil {
		return runtimeFault("NOT_FOUND", "Memory file version was not found.")
	}
	if _, err := loadMemoryRevision(ctx, tx.snapshot, ref, head); err != nil || exists {
		return err
	}
	return tx.put(coordinate, ref)
}

func (s *TenantStore) authorizeFileMaintenance(ctx context.Context, tx *runtimeMutation, key storage.ProjectKey, bearer string) (heldTask, error) {
	held, err := tx.authorizeKnowledgeWrite(ctx, key, bearer)
	if err != nil {
		return held, err
	}
	if err := requireMemoryScope(held.actor, storage.MemoryRef{Scope: "file"}); err != nil {
		return held, err
	}
	return held, s.requireKnowledgeKeys()
}

// RetainRuntimeMemoryFiles publishes a cleanup and its original result at the same root.
func (s *TenantStore) RetainRuntimeMemoryFiles(ctx context.Context, key storage.ProjectKey, bearer string,
	in storage.MemoryFileRetentionInput,
) (storage.MemoryFileRetentionReport, error) {
	if err := validateFileRetention(key, in); err != nil {
		return storage.MemoryFileRetentionReport{}, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	// Only an applied batch has a durable acknowledgment. Preview stays live.
	request := in.RequestID
	if !in.Apply {
		request = ""
	}
	out, err := runRuntimeReceiptCommand(ctx, s, key.Tenant, request, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.MemoryFileRetentionReport, error) {
		held, err := s.authorizeFileMaintenance(ctx, tx, key, bearer)
		if err != nil {
			return storage.MemoryFileRetentionReport{}, err
		}
		return in.Record(ctx, receipts, func() (storage.MemoryFileRetentionReport, error) {
			state, expired, err := planMemoryFileRetention(ctx, tx.snapshot, key, in, held.at)
			if err != nil {
				return storage.MemoryFileRetentionReport{}, err
			}
			out := storage.MemoryFileRetentionReport{Project: key.Project, Applied: in.Apply, FileVersions: len(expired)}
			if !in.Apply || len(expired) == 0 {
				return out, nil
			}
			if err := tx.pruneMemoryFiles(state.heads, expired); err != nil {
				return out, err
			}
			return out, tx.publishKnowledgeEvent(&held, "knowledge_retention_applied")
		})
	})
	if request != "" {
		err = reconcileRequestMutation(request, err, "")
	}
	return out, err
}

func validateFileRetention(key storage.ProjectKey, in storage.MemoryFileRetentionInput) error {
	if !validProject(key) || in.Project != key.Project || in.FileKeepVersions < 1 || in.FileMaxAgeHours < 1 ||
		in.FileMaxAgeHours > 24*365*100 || in.Limit < 1 || in.Limit > 1000 {
		return runtimeFault("VALIDATION", "Supply a positive retention policy and a batch limit from 1 through 1000.")
	}
	return nil
}

func planMemoryFileRetention(ctx context.Context, view Snapshot, key storage.ProjectKey, in storage.MemoryFileRetentionInput,
	at time.Time,
) (memoryFileRetentionState, []memoryFileRevisionAge, error) {
	state, err := readMemoryFileRetentionState(ctx, view, key)
	if err != nil {
		return state, nil, err
	}
	cutoff := at.Add(-time.Duration(in.FileMaxAgeHours) * time.Hour)
	expired, err := state.expired(in.FileKeepVersions, in.Limit, cutoff)
	return state, expired, err
}

type memoryFileRevisionAge struct {
	ref     storage.MemoryRef
	created time.Time
}

type memoryFileRetentionState struct {
	heads     map[storage.MemoryRef]runtimeMemoryHead
	pruned    map[storage.MemoryRef][]memoryVersionRange
	revisions map[storage.MemoryRef][]memoryFileRevisionAge
	protected map[storage.MemoryRef]bool
}

func readMemoryFileRetentionState(ctx context.Context, view Snapshot, key storage.ProjectKey) (memoryFileRetentionState, error) {
	state := memoryFileRetentionState{
		heads:     map[storage.MemoryRef]runtimeMemoryHead{},
		pruned:    map[storage.MemoryRef][]memoryVersionRange{},
		revisions: map[storage.MemoryRef][]memoryFileRevisionAge{},
		protected: map[storage.MemoryRef]bool{},
	}
	filePrefix := key.Project + "/file///"
	conflictPrefix := key.Project + "/"
	err := walkReachableNodes(ctx, view.head.root, view.readNodeBody, func(_ string, node treeNode, _ []byte) error {
		family, coordinate, _ := strings.Cut(node.Key, "/")
		switch family {
		case "memory-head", "memory-revision", "memory-file-pin", "memory-file-pruned":
			path, ok := strings.CutPrefix(coordinate, filePrefix)
			if !ok {
				return nil
			}
			return state.addFileRecord(key, family, path, node)
		case "memory-file-conflict":
			id, ok := strings.CutPrefix(coordinate, conflictPrefix)
			if !ok {
				return nil
			}
			row, err := decodeArchiveValue[runtimeMemoryFileConflict](node.Value)
			if err != nil || !row.matches(key, id) {
				return ErrNodeIntegrity
			}
			ref := row.File.Address()
			for _, version := range []int{row.Base, row.Observed, row.Resolved} {
				if version != 0 {
					ref.Version = version
					state.protected[ref] = true
				}
			}
		}
		return nil
	})
	if err != nil {
		return state, err
	}
	for ref, spans := range state.pruned {
		head, found := state.heads[ref]
		head.Pruned = spans
		if !found || !validStoredMemoryHead(head) {
			return state, ErrNodeIntegrity
		}
		state.heads[ref] = head
	}
	return state, nil
}

func (state memoryFileRetentionState) addFileRecord(key storage.ProjectKey, family, path string, node treeNode) error {
	switch family {
	case "memory-head":
		ref := storage.MemoryRef{Project: key.Project, Scope: "file", Key: path}
		head, err := decodeArchiveValue[runtimeMemoryHead](node.Value)
		if err != nil || !validMemoryRef(key, ref) || !validStoredMemoryHead(head) {
			return ErrNodeIntegrity
		}
		state.heads[ref] = head
	case "memory-file-pruned":
		ref := storage.MemoryRef{Project: key.Project, Scope: "file", Key: path}
		spans, err := decodeArchiveValue[[]memoryVersionRange](node.Value)
		if err != nil || !validMemoryRef(key, ref) || len(spans) == 0 {
			return ErrNodeIntegrity
		}
		state.pruned[ref] = spans
	case "memory-revision":
		row, err := decodeArchiveValue[runtimeMemoryRevision](node.Value)
		if err != nil || row.Ref.Scope != "file" || row.Ref.Version == 0 || memoryRevisionKey(row.Ref) != node.Key ||
			!validMemoryRef(key, row.Ref) || !validStoredMemoryRevision(row, row.Ref) {
			return ErrNodeIntegrity
		}
		ref := row.Ref
		ref.Version = 0
		state.revisions[ref] = append(state.revisions[ref], memoryFileRevisionAge{ref: row.Ref, created: row.Created})
	case "memory-file-pin":
		ref, err := decodeArchiveValue[storage.MemoryRef](node.Value)
		if err != nil || ref.Scope != "file" || ref.Version == 0 || memoryFilePinKey(ref) != node.Key || !validMemoryRef(key, ref) {
			return ErrNodeIntegrity
		}
		state.protected[ref] = true
	}
	return nil
}

func (state memoryFileRetentionState) expired(keep, limit int, cutoff time.Time) ([]memoryFileRevisionAge, error) {
	var candidates []memoryFileRevisionAge
	if len(state.heads) != len(state.revisions) {
		return nil, ErrNodeIntegrity
	}
	for ref, revisions := range state.revisions {
		head, exists := state.heads[ref]
		if !exists || head.retainedVersions() != len(revisions) {
			return nil, ErrNodeIntegrity
		}
		slices.SortFunc(revisions, func(a, b memoryFileRevisionAge) int { return cmp.Compare(b.ref.Version, a.ref.Version) })
		for pos, row := range revisions {
			version := row.ref.Version
			if version > head.Version || head.prunedRange(version) != nil {
				return nil, ErrNodeIntegrity
			}
			if pos >= keep && version != head.Retired && !state.protected[row.ref] && row.created.Before(cutoff) {
				candidates = append(candidates, row)
			}
		}
	}
	slices.SortFunc(candidates, func(a, b memoryFileRevisionAge) int {
		return cmp.Or(a.created.Compare(b.created), cmp.Compare(a.ref.Key, b.ref.Key), cmp.Compare(a.ref.Version, b.ref.Version))
	})
	return candidates[:min(len(candidates), limit)], nil
}

func (head runtimeMemoryHead) retainedVersions() int {
	count := head.Version
	for _, span := range head.Pruned {
		count -= span.Last - span.First + 1
	}
	return count
}

func (tx *runtimeMutation) pruneMemoryFiles(heads map[storage.MemoryRef]runtimeMemoryHead, expired []memoryFileRevisionAge) error {
	byFile := map[storage.MemoryRef][]memoryVersionRange{}
	for _, row := range expired {
		tx.changes = append(tx.changes, Mutation{Key: memoryRevisionKey(row.ref), Delete: true})
		ref := row.ref
		ref.Version = 0
		byFile[ref] = append(byFile[ref], memoryVersionRange{First: row.ref.Version, Last: row.ref.Version})
	}
	refs := make([]storage.MemoryRef, 0, len(byFile))
	for ref := range byFile {
		refs = append(refs, ref)
	}
	slices.SortFunc(refs, func(a, b storage.MemoryRef) int { return cmp.Compare(a.Key, b.Key) })
	for _, ref := range refs {
		head := heads[ref]
		head.Pruned = mergeMemoryVersionRanges(append(head.Pruned, byFile[ref]...))
		if err := tx.put(memoryFilePrunedKey(ref), head.Pruned); err != nil {
			return err
		}
	}
	return nil
}

func mergeMemoryVersionRanges(ranges []memoryVersionRange) []memoryVersionRange {
	slices.SortFunc(ranges, func(a, b memoryVersionRange) int { return cmp.Compare(a.First, b.First) })
	out := ranges[:0]
	for _, span := range ranges {
		if n := len(out); n > 0 && out[n-1].Last+1 >= span.First {
			out[n-1].Last = max(out[n-1].Last, span.Last)
		} else {
			out = append(out, span)
		}
	}
	return out
}
