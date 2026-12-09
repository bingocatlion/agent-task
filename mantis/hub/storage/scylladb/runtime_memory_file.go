// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeMemoryFiles = (*TenantStore)(nil)

func validRuntimeFile(key storage.ProjectKey, ref storage.MemoryFileRef) bool {
	return validProject(key) && ref.Project == key.Project && ref.Version >= 0 &&
		storage.ValidRuntimeIdentifier(ref.Machine) && ref.ValidPath()
}

func (s *TenantStore) memoryFileHead(ctx context.Context, view Snapshot, ref storage.MemoryRef) (runtimeMemoryHead, *storage.RuntimeMemoryRecord, error) {
	head, err := readMemoryHead(ctx, view, ref)
	if err != nil || head.Version <= head.Retired {
		return head, nil, err
	}
	row, err := s.readMemoryRevision(ctx, view, ref, head)
	return head, &row, err
}

func fileHead(head runtimeMemoryHead, current *storage.RuntimeMemoryRecord) storage.MemoryFileHead {
	if current == nil {
		return storage.FileMemoryHead(head.Version, head.Retired, "")
	}
	return storage.FileMemoryHead(head.Version, head.Retired, current.Body)
}

func (s *TenantStore) ReadRuntimeMemoryFileHead(ctx context.Context, key storage.ProjectKey, bearer string, in storage.MemoryFileRef) (_ storage.MemoryFileHead, resultErr error) {
	if !validRuntimeFile(key, in) || in.Version != 0 {
		return storage.MemoryFileHead{}, runtimeFault("VALIDATION", "Supply a supported backup path without a version.")
	}
	ref := in.Address()
	view, err := s.openMemory(ctx, key, bearer, ref)
	if err != nil {
		return storage.MemoryFileHead{}, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	head, current, err := s.memoryFileHead(ctx, view, ref)
	return fileHead(head, current), err
}

func (s *TenantStore) SyncRuntimeMemoryFile(ctx context.Context, key storage.ProjectKey, bearer string, in storage.RuntimeMemoryFileSync) (storage.MemoryFileSyncResult, error) {
	if !validRuntimeFile(key, in.MemoryFileRef) || in.Version != 0 || in.ExpectedVersion < 0 || !validMemoryFileCommand(in.RequestID, in.Fingerprint, in.Body) {
		return storage.MemoryFileSyncResult{}, runtimeFault("VALIDATION", "Supply an expected version, request ID and a supported UTF-8 file.")
	}
	return s.memoryFileCommand(ctx, key, bearer, storage.MemoryFileSyncKind, in.RequestID, in.Fingerprint,
		func(tx *runtimeMutation, held *heldTask) (storage.MemoryFileSyncResult, error) {
			return s.syncMemoryFile(ctx, tx, held, in)
		})
}

func (s *TenantStore) ReadRuntimeMemoryFileSyncReceipt(ctx context.Context, key storage.ProjectKey, bearer string,
	in storage.MemoryFileSyncReceiptQuery,
) (storage.MemoryFileSyncReceipt, error) {
	if !validProject(key) || !in.ValidFor(key.Project) {
		return storage.MemoryFileSyncReceipt{}, runtimeFault("VALIDATION", "Supply the original memory synchronization coordinates.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return readRuntimeReceiptSnapshot(ctx, s, key.Tenant, func(tx *runtimeMutation, _ bool) (storage.MemoryFileSyncReceipt, error) {
		held, err := tx.authorizeKnowledgeWrite(ctx, key, bearer)
		if err != nil {
			return storage.MemoryFileSyncReceipt{}, err
		}
		if err := requireMemoryScope(held.actor, storage.MemoryRef{Scope: "file"}); err != nil {
			return storage.MemoryFileSyncReceipt{}, err
		}
		receipts := runtimeKeyedReceipts[storage.CommandKey]{tx: tx, coordinate: claimReceiptKey}
		return in.Read(ctx, receipts, held.actor.ID)
	})
}

func validMemoryFileCommand(request, fingerprint, body string) bool {
	return storage.ValidRuntimeIdentifier(request) && validNodeRef(fingerprint) && len(body) <= 256*1024 && storage.ValidTaskText(body)
}

func (s *TenantStore) memoryFileCommand(ctx context.Context, key storage.ProjectKey, bearer, kind, request, fingerprint string,
	apply func(*runtimeMutation, *heldTask) (storage.MemoryFileSyncResult, error),
) (storage.MemoryFileSyncResult, error) {
	var out storage.MemoryFileSyncResult
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runRuntimeReceiptCommand(ctx, s, key.Tenant, request, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.MemoryFileSyncResult, error) {
		held, err := tx.authorizeKnowledgeWrite(ctx, key, bearer)
		if err != nil {
			return out, err
		}
		if err := requireMemoryScope(held.actor, storage.MemoryRef{Scope: "file"}); err != nil {
			return out, err
		}
		if err := s.requireKnowledgeKeys(); err != nil {
			return out, err
		}
		command := storage.CommandKey{Project: key.Project, Principal: held.actor.ID, Kind: kind, RequestID: request}
		prior, found, err := receipts.Find(ctx, command)
		if err != nil {
			return out, err
		}
		if found {
			if prior.Fingerprint != fingerprint {
				return out, runtimeFault("CONFLICT", "Request ID was already used with different command parameters.")
			}
			var saved storage.MemoryFileSyncResult
			err := json.Unmarshal(prior.Body, &saved)
			return saved, err
		}
		result, err := apply(tx, &held)
		if err != nil {
			return out, err
		}
		body, err := json.Marshal(result)
		if err != nil {
			return out, err
		}
		return result, receipts.Save(ctx, command, storage.Receipt{Fingerprint: fingerprint, Body: body})
	})
}

func (s *TenantStore) syncMemoryFile(ctx context.Context, tx *runtimeMutation, held *heldTask, in storage.RuntimeMemoryFileSync) (storage.MemoryFileSyncResult, error) {
	ref := in.Address()
	head, current, err := s.memoryFileHead(ctx, tx.snapshot, ref)
	if err != nil {
		return storage.MemoryFileSyncResult{}, err
	}
	if in.ExpectedVersion > head.Version {
		return storage.MemoryFileSyncResult{}, runtimeFault("CONFLICT", "The supplied memory file version has not been published.")
	}
	out := storage.MemoryFileSyncResult{Head: fileHead(head, current)}
	switch {
	case current != nil && current.Body == in.Body:
		out.State = "unchanged"
	case in.ExpectedVersion == head.Version && !out.Head.Deleted:
		row, err := s.appendMemoryRevision(ctx, tx, held, storage.RuntimeMemoryWrite{
			MemoryRef: ref, Body: in.Body, ExpectedVersion: &in.ExpectedVersion,
		}, head)
		if err != nil {
			return storage.MemoryFileSyncResult{}, err
		}
		out.State = "applied"
		out.Head = storage.FileMemoryHead(row.Version, head.Retired, row.Body)
	default:
		out.State = "conflict"
		out.ConflictID, err = s.recordMemoryFileConflict(ctx, tx, held, in, head.Version)
	}
	return out, err
}
