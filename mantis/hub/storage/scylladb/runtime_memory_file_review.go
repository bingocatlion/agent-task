// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"slices"
	"time"

	"mantis.local/mantis/hub/storage"
)

type runtimeMemoryFileConflict struct {
	File       storage.MemoryFileRef
	Base       int
	Observed   int
	Digest     string
	Envelope   []byte
	CreatedBy  string
	CreatedAt  time.Time
	Resolution string
	Resolved   int
	ResolvedBy string
	ResolvedAt *time.Time
}

func memoryFileConflictKey(project, id string) string {
	return "memory-file-conflict/" + project + "/" + id
}

func memoryFilePendingKey(project string) string {
	return "memory-file-conflicts/" + project
}

func (c runtimeMemoryFileConflict) matches(key storage.ProjectKey, id string) bool {
	if !validRuntimeFile(key, c.File) || c.File.Version != 0 || !validNodeRef(c.Digest) || len(c.Envelope) == 0 ||
		c.Base < 0 || c.Observed < 1 || c.Base > c.Observed || c.CreatedAt.IsZero() || !storage.ValidRuntimeIdentifier(c.CreatedBy) ||
		id != storage.FileMemoryConflictID(c.File, c.Base, c.Observed, c.Digest) {
		return false
	}
	if c.Resolution == "" {
		return c.Resolved == 0 && c.ResolvedBy == "" && c.ResolvedAt == nil
	}
	return validFileResolution(c.Resolution) && c.Resolved >= c.Observed &&
		storage.ValidRuntimeIdentifier(c.ResolvedBy) && c.ResolvedAt != nil && !c.ResolvedAt.Before(c.CreatedAt)
}

func validFileResolution(decision string) bool {
	return decision == "current" || decision == "incoming" || decision == "merged"
}

func (c runtimeMemoryFileConflict) summary(id string) storage.RuntimeMemoryFileConflict {
	return storage.RuntimeMemoryFileConflict{
		MemoryFileRef: c.File, ID: id, BaseVersion: c.Base, ObservedVersion: c.Observed, IncomingDigest: c.Digest,
		CreatedBy: c.CreatedBy, CreatedAt: c.CreatedAt, Resolution: c.Resolution, ResolvedVersion: c.Resolved,
		ResolvedBy: c.ResolvedBy, ResolvedAt: c.ResolvedAt,
	}
}

func loadMemoryFileConflict(ctx context.Context, view Snapshot, key storage.ProjectKey, id string) (runtimeMemoryFileConflict, bool, error) {
	row, found, err := record[runtimeMemoryFileConflict](ctx, view, memoryFileConflictKey(key.Project, id))
	if err == nil && found && !row.matches(key, id) {
		err = ErrNodeIntegrity
	}
	return row, found, err
}

func (s *TenantStore) openMemoryFileCandidate(ctx context.Context, view Snapshot, key storage.ProjectKey, id string) (runtimeMemoryFileConflict, string, error) {
	row, found, err := loadMemoryFileConflict(ctx, view, key, id)
	if err != nil {
		return row, "", err
	}
	if !found {
		return row, "", runtimeFault("NOT_FOUND", "Memory file conflict not found.")
	}
	body, err := s.contentKeys.Open(key.Tenant, key.Project, []byte(memoryFileConflictKey(key.Project, id)), row.Envelope)
	if err == nil && storage.FileMemoryHead(1, 0, string(body)).Digest != row.Digest {
		err = ErrNodeIntegrity
	}
	return row, string(body), err
}

func (s *TenantStore) recordMemoryFileConflict(ctx context.Context, tx *runtimeMutation, held *heldTask, in storage.RuntimeMemoryFileSync, observed int) (string, error) {
	digest := storage.FileMemoryHead(1, 0, in.Body).Digest
	id := storage.FileMemoryConflictID(in.MemoryFileRef, in.ExpectedVersion, observed, digest)
	key := storage.ProjectKey{Tenant: tx.snapshot.tenant, Project: in.Project}
	if _, found, err := loadMemoryFileConflict(ctx, tx.snapshot, key, id); err != nil || found {
		return id, err
	}
	coordinate := memoryFileConflictKey(in.Project, id)
	envelope, err := s.contentKeys.Seal(key.Tenant, key.Project, []byte(coordinate), []byte(in.Body))
	if err != nil {
		return "", err
	}
	row := runtimeMemoryFileConflict{
		File: in.MemoryFileRef, Base: in.ExpectedVersion, Observed: observed,
		Digest: digest, Envelope: envelope, CreatedBy: held.actor.ID, CreatedAt: held.at,
	}
	if err := tx.put(coordinate, row); err != nil {
		return "", err
	}
	if err := tx.editPendingMemoryFileConflicts(ctx, in.Project, id, false); err != nil {
		return "", err
	}
	return id, tx.publishMemoryFileEvent(held, "memory_file_conflict", id)
}

func (tx *runtimeMutation) editPendingMemoryFileConflicts(ctx context.Context, project, id string, remove bool) error {
	key := memoryFilePendingKey(project)
	ids, err := readRuntimeIDDirectory(ctx, tx.snapshot, key)
	if err != nil {
		return err
	}
	index, found := slices.BinarySearch(ids, id)
	if found != remove {
		return ErrNodeIntegrity
	}
	if remove {
		ids = slices.Delete(ids, index, index+1)
	} else {
		ids = slices.Insert(ids, index, id)
	}
	return tx.put(key, ids)
}

func (tx *runtimeMutation) publishMemoryFileEvent(held *heldTask, kind, conflict string) error {
	if err := tx.event(&held.project, storage.RuntimeProjectEvent{
		Actor: held.actor.ID, Kind: kind, Status: conflict, At: held.at,
	}); err != nil {
		return err
	}
	return tx.put("project/"+held.project.ID, held.project)
}

func (s *TenantStore) ListRuntimeMemoryFileConflicts(ctx context.Context, key storage.ProjectKey, bearer, machine, after string) (_ storage.RuntimeMemoryFileConflicts, resultErr error) {
	var out storage.RuntimeMemoryFileConflicts
	if !validProject(key) || (machine != "" && !storage.ValidRuntimeIdentifier(machine)) || (after != "" && !storage.ValidRuntimeIdentifier(after)) {
		return out, runtimeFault("VALIDATION", "Invalid machine or cursor for memory file conflicts.")
	}
	view, err := s.openMemory(ctx, key, bearer, storage.MemoryRef{Project: key.Project, Scope: "file"})
	if err != nil {
		return out, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	ids, err := readRuntimeIDDirectory(ctx, view, memoryFilePendingKey(key.Project))
	if err != nil {
		return out, err
	}
	out.Items = []storage.RuntimeMemoryFileConflict{}
	const pageSize = 100
	index, found := slices.BinarySearch(ids, after)
	if found {
		index++
	}
	for _, id := range ids[index:] {
		row, found, err := loadMemoryFileConflict(ctx, view, key, id)
		if err != nil {
			return out, err
		}
		if !found || row.Resolution != "" {
			return out, ErrNodeIntegrity
		}
		if machine != "" && row.File.Machine != machine {
			continue
		}
		if len(out.Items) == pageSize {
			out.NextAfterID = out.Items[pageSize-1].ID
			break
		}
		out.Items = append(out.Items, row.summary(id))
	}
	return out, nil
}

func (s *TenantStore) ReadRuntimeMemoryFileConflict(ctx context.Context, key storage.ProjectKey, bearer, id string) (_ storage.RuntimeMemoryFileConflict, resultErr error) {
	var out storage.RuntimeMemoryFileConflict
	if !validProject(key) || !storage.ValidRuntimeIdentifier(id) {
		return out, runtimeFault("VALIDATION", "Supply a valid memory file conflict ID.")
	}
	view, err := s.openMemory(ctx, key, bearer, storage.MemoryRef{Project: key.Project, Scope: "file"})
	if err != nil {
		return out, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	row, incoming, err := s.openMemoryFileCandidate(ctx, view, key, id)
	if err != nil {
		return out, err
	}
	out = row.summary(id)
	out.Incoming = incoming
	ref := row.File.Address()
	head, current, err := s.memoryFileHead(ctx, view, ref)
	if err != nil {
		return out, err
	}
	if head.Version < row.Observed || head.Version < row.Resolved {
		return out, ErrNodeIntegrity
	}
	out.Head, out.Current = fileHead(head, current), current
	out.Base, err = s.memoryFileConflictRevision(ctx, view, ref, head, row.Base)
	if err != nil {
		return out, err
	}
	out.Observed, err = s.memoryFileConflictRevision(ctx, view, ref, head, row.Observed)
	return out, err
}

func (s *TenantStore) memoryFileConflictRevision(ctx context.Context, view Snapshot, ref storage.MemoryRef, head runtimeMemoryHead, version int) (*storage.RuntimeMemoryRecord, error) {
	if version <= head.Retired || head.prunedRange(version) != nil {
		return nil, nil
	}
	ref.Version = version
	row, err := s.readMemoryRevision(ctx, view, ref, head)
	return &row, err
}

func (s *TenantStore) ResolveRuntimeMemoryFileConflict(ctx context.Context, key storage.ProjectKey, bearer string, in storage.RuntimeMemoryFileResolution) (storage.MemoryFileSyncResult, error) {
	if !validProject(key) || !storage.ValidRuntimeIdentifier(in.ConflictID) || in.ExpectedVersion < 1 ||
		!validFileResolution(in.Resolution) || !validMemoryFileCommand(in.RequestID, in.Fingerprint, in.Body) {
		return storage.MemoryFileSyncResult{}, runtimeFault("VALIDATION", "Supply a conflict ID, current version, resolution and request ID.")
	}
	return s.memoryFileCommand(ctx, key, bearer, "memory-file-resolve", in.RequestID, in.Fingerprint,
		func(tx *runtimeMutation, held *heldTask) (storage.MemoryFileSyncResult, error) {
			return s.resolveMemoryFileConflict(ctx, tx, held, key, in)
		})
}

func (s *TenantStore) resolveMemoryFileConflict(ctx context.Context, tx *runtimeMutation, held *heldTask, key storage.ProjectKey, in storage.RuntimeMemoryFileResolution) (storage.MemoryFileSyncResult, error) {
	var out storage.MemoryFileSyncResult
	row, incoming, err := s.openMemoryFileCandidate(ctx, tx.snapshot, key, in.ConflictID)
	if err != nil {
		return out, err
	}
	if row.Resolution != "" {
		return out, runtimeFault("CONFLICT", "This memory file conflict has already been resolved.")
	}
	ref := row.File.Address()
	head, current, err := s.memoryFileHead(ctx, tx.snapshot, ref)
	if err != nil {
		return out, err
	}
	if head.Version < row.Observed {
		return out, ErrNodeIntegrity
	}
	observed := fileHead(head, current)
	if observed.Version != in.ExpectedVersion || observed.Deleted != in.ExpectedDeleted {
		return out, runtimeFault("CONFLICT", "The memory file changed. Review the current version before deciding.")
	}
	if in.Resolution != "current" {
		body := incoming
		if in.Resolution == "merged" {
			body = in.Body
		}
		saved, err := s.appendMemoryRevision(ctx, tx, held, storage.RuntimeMemoryWrite{
			MemoryRef: ref, Body: body, ExpectedVersion: &in.ExpectedVersion,
		}, head)
		if err != nil {
			return out, err
		}
		observed = storage.FileMemoryHead(saved.Version, head.Retired, saved.Body)
	}
	row.Resolution, row.Resolved, row.ResolvedAt, row.ResolvedBy = in.Resolution, observed.Version, &held.at, held.actor.ID
	if err := tx.put(memoryFileConflictKey(key.Project, in.ConflictID), row); err != nil {
		return out, err
	}
	if err := tx.editPendingMemoryFileConflicts(ctx, key.Project, in.ConflictID, true); err != nil {
		return out, err
	}
	result := storage.MemoryFileSyncResult{State: "resolved", Head: observed, ConflictID: in.ConflictID}
	return result, tx.publishMemoryFileEvent(held, "memory_file_conflict_resolved", in.ConflictID)
}
