// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

func (s *PostgresRuntime) memoryFiles() storage.RuntimeMemoryFiles {
	backend, _ := s.schema.(storage.RuntimeMemoryFiles)
	return backend
}

func (s *PostgresRuntime) memoryFileReceipts() storage.RuntimeMemoryFileReceipts {
	backend, _ := s.schema.(storage.RuntimeMemoryFileReceipts)
	return backend
}

// putMemoryFile forwards workspace backups to the shared keyed memory writer.
func (s *PostgresRuntime) putMemoryFile(ctx context.Context, actor Actor, in MemoryFileInput) (Memory, error) {
	draft, err := in.memoryInput(actor)
	if err != nil {
		return Memory{}, err
	}
	return s.putMemory(ctx, actor, draft)
}

func (s *PostgresRuntime) getMemoryFile(ctx context.Context, actor Actor, in MemoryFileRef) (Memory, error) {
	ref, err := memoryFileReference(actor, in)
	if err != nil {
		return Memory{}, err
	}
	return s.getMemory(ctx, actor, ref)
}

func (s *PostgresRuntime) memoryFileHead(ctx context.Context, actor Actor, in MemoryFileRef) (MemoryFileHead, error) {
	if _, err := memoryFileReference(actor, in); err != nil {
		return MemoryFileHead{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return MemoryFileHead{}, err
	}
	return s.memoryFiles().ReadRuntimeMemoryFileHead(ctx, s.projectKey(in.Project), actor.runtimeCredential, in)
}

func (s *PostgresRuntime) syncMemoryFile(ctx context.Context, actor Actor, in MemoryFileSyncInput) (MemoryFileSyncResult, error) {
	if _, err := prepareMemoryFileSync(actor, in); err != nil {
		return MemoryFileSyncResult{}, err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return MemoryFileSyncResult{}, err
	}
	return s.memoryFiles().SyncRuntimeMemoryFile(ctx, s.projectKey(in.Project), actor.runtimeCredential, storage.RuntimeMemoryFileSync{
		MemoryFileRef: in.MemoryFileRef, ExpectedVersion: *in.ExpectedVersion, Body: sanitizeMemory(in.Content),
		RequestID: in.RequestID, Fingerprint: hash(string(payload)),
	})
}

func (s *PostgresRuntime) memoryFileSyncReceipt(ctx context.Context, actor Actor, in MemoryFileSyncReceiptQuery) (MemoryFileSyncReceipt, error) {
	return s.readMemoryFileReceipt(ctx, actor, in, storage.MemoryFileSyncKind)
}

func (s *PostgresRuntime) memoryFileResolutionReceipt(ctx context.Context, actor Actor, in MemoryFileReceiptQuery) (MemoryFileReceipt, error) {
	return s.readMemoryFileReceipt(ctx, actor, in, storage.MemoryFileResolveKind)
}

func (s *PostgresRuntime) readMemoryFileReceipt(ctx context.Context, actor Actor, in MemoryFileReceiptQuery, kind string) (MemoryFileReceipt, error) {
	if err := authorizeMemoryFileReceipt(actor, in, kind); err != nil {
		return MemoryFileReceipt{}, err
	}
	return s.memoryFileReceipts().ReadRuntimeMemoryFileReceipt(ctx, s.projectKey(in.Project), actor.runtimeCredential, kind, in)
}

func (s *PostgresRuntime) memoryFileConflicts(ctx context.Context, actor Actor, in MemoryFileConflictsQuery) (MemoryFileConflictPage, error) {
	if err := ownerOnly(actor); err != nil {
		return MemoryFileConflictPage{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return MemoryFileConflictPage{}, err
	}
	if (in.Machine != "" && !validID(in.Machine)) || (in.AfterID != "" && !validID(in.AfterID)) {
		return MemoryFileConflictPage{}, fault("VALIDATION", "Invalid machine or cursor for memory file conflicts.")
	}
	rows, err := s.memoryFiles().ListRuntimeMemoryFileConflicts(ctx, s.projectKey(in.Project), actor.runtimeCredential, in.Machine, in.AfterID)
	if err != nil {
		return MemoryFileConflictPage{}, err
	}
	return runtimeMemoryFileConflictPage(rows), nil
}

func (s *PostgresRuntime) memoryFileConflict(ctx context.Context, actor Actor, in MemoryFileConflictRef) (MemoryFileConflict, error) {
	if err := in.authorize(actor); err != nil {
		return MemoryFileConflict{}, err
	}
	row, err := s.memoryFiles().ReadRuntimeMemoryFileConflict(ctx, s.projectKey(in.Project), actor.runtimeCredential, in.ConflictID)
	if err != nil {
		return MemoryFileConflict{}, err
	}
	row.Project, row.ID = in.Project, in.ConflictID
	return runtimeMemoryFileConflict(row), nil
}

func (s *PostgresRuntime) resolveMemoryFileConflict(ctx context.Context, actor Actor, in MemoryFileResolutionInput) (MemoryFileSyncResult, error) {
	if err := validateMemoryFileResolution(actor, in); err != nil {
		return MemoryFileSyncResult{}, err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return MemoryFileSyncResult{}, err
	}
	cmd := storage.RuntimeMemoryFileResolution{
		ConflictID: in.ConflictID, ExpectedVersion: in.ExpectedVersion, ExpectedDeleted: in.ExpectedDeleted,
		Resolution: in.Resolution, RequestID: in.RequestID, Fingerprint: hash(string(payload)),
	}
	if in.Content != nil {
		cmd.Body = sanitizeMemory(*in.Content)
	}
	return s.memoryFiles().ResolveRuntimeMemoryFileConflict(ctx, s.projectKey(in.Project), actor.runtimeCredential, cmd)
}
