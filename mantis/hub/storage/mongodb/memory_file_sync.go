// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

const (
	memoryFileSyncKind    = storage.MemoryFileSyncKind
	memoryFileResolveKind = "memory-file-resolve"
)

// validMemoryFile checks the portable backup address and excludes foreign projects.
func validMemoryFile(key storage.ProjectKey, ref storage.MemoryFileRef) bool {
	return validProjectKey(key) && ref.Project == key.Project && identifier.MatchString(ref.Machine) &&
		ref.ValidPath() && storage.ValidTaskText(ref.LogicalPath)
}

// ReadRuntimeMemoryFileHead reports the exact current digest or the soft-delete boundary.
func (s *Store) ReadRuntimeMemoryFileHead(ctx context.Context, key storage.ProjectKey, token string, ref storage.MemoryFileRef) (storage.MemoryFileHead, error) {
	var zero storage.MemoryFileHead
	if !validMemoryFile(key, ref) || ref.Version != 0 {
		return zero, fault("VALIDATION", "Supply a supported backup path without a version.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.MemoryFileHead, error) {
		p, err := s.readMemoryFileProject(ctx, key, token)
		if err != nil {
			return zero, err
		}
		head, current, err := s.openWorkspaceFile(ctx, p.ID, ref)
		return storage.FileMemoryHead(head.Version, head.Retired, current.Body), err
	})
}

// SyncRuntimeMemoryFile publishes a matching edit or stores a protected candidate for review.
func (s *Store) SyncRuntimeMemoryFile(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeMemoryFileSync) (storage.MemoryFileSyncResult, error) {
	if !validMemoryFile(key, in.MemoryFileRef) || in.Version != 0 || in.ExpectedVersion < 0 || !identifier.MatchString(in.RequestID) ||
		!storage.ValidSHA256(in.Fingerprint) || !utf8.ValidString(in.Body) || len(in.Body) > maxRuntimeMemoryBytes {
		return storage.MemoryFileSyncResult{}, fault("VALIDATION", "Supply an expected version, request ID and a supported UTF-8 file.")
	}
	return s.memoryFileCommand(ctx, key, token, memoryFileSyncKind, in.RequestID, in.Fingerprint,
		func(ctx context.Context, p *projectState, actor string) (storage.MemoryFileSyncResult, error) {
			return s.syncMemoryFile(ctx, p, actor, in)
		})
}

func (s *Store) ReadRuntimeMemoryFileSyncReceipt(ctx context.Context, key storage.ProjectKey, token string,
	in storage.MemoryFileSyncReceiptQuery,
) (storage.MemoryFileSyncReceipt, error) {
	if !validProjectKey(key) || !in.ValidFor(key.Project) {
		return storage.MemoryFileSyncReceipt{}, fault("VALIDATION", "Supply the original memory synchronization coordinates.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runReceiptSnapshot(ctx, s.db.Client(), func(ctx context.Context) (storage.MemoryFileSyncReceipt, error) {
		actor, p, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return storage.MemoryFileSyncReceipt{}, err
		}
		if err := checkMemoryScope(actor, storage.MemoryRef{Scope: "file"}); err != nil {
			return storage.MemoryFileSyncReceipt{}, err
		}
		id := receiptID{Scope: p.ID, Principal: actor.ID, Kind: memoryFileSyncKind, Request: in.RequestID}
		out, found, err := readTaskResultReceipt[storage.MemoryFileSyncResult](ctx, s, id, in.InputSHA256)
		if errors.Is(err, errMutationReceiptUnconfirmed) {
			return storage.MemoryFileSyncReceipt{}, nil
		}
		if err != nil || !found {
			return storage.MemoryFileSyncReceipt{}, err
		}
		if !validMemoryFileResult(memoryFileSyncKind, out) {
			return storage.MemoryFileSyncReceipt{}, errors.New("MongoDB memory file receipt contains invalid metadata")
		}
		return storage.MemoryFileSyncReceipt{Result: &out}, nil
	})
}

// readMemoryFileProject checks current Owner authority before touching backup metadata.
func (s *Store) readMemoryFileProject(ctx context.Context, key storage.ProjectKey, token string) (projectState, error) {
	actor, p, err := s.readAuthorizedProject(ctx, key, token)
	if err == nil {
		err = checkMemoryScope(actor, storage.MemoryRef{Scope: "file"})
	}
	return p, err
}

// openWorkspaceFile obtains the visible revision without exposing retired content.
func (s *Store) openWorkspaceFile(ctx context.Context, p projectID, ref storage.MemoryFileRef) (memoryHead, storage.RuntimeMemoryRecord, error) {
	var record storage.RuntimeMemoryRecord
	head, err := s.readMemoryHead(ctx, memoryKey(p, ref.Address()))
	if err == nil && head.Version > head.Retired {
		record, err = s.readMemoryVersion(ctx, head, head.Version)
	}
	return head, record, err
}

// memoryFileCommand fences Owner writes and records a content-free receipt in the same transaction.
func (s *Store) memoryFileCommand(ctx context.Context, key storage.ProjectKey, token, kind, request, fingerprint string,
	apply func(context.Context, *projectState, string) (storage.MemoryFileSyncResult, error)) (storage.MemoryFileSyncResult, error) {
	var zero storage.MemoryFileSyncResult
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(key), request, func(ctx context.Context, recoveryOnly bool) (storage.MemoryFileSyncResult, error) {
		actor, p, err := s.fenceOwnerProject(ctx, key, token)
		if err != nil {
			return zero, err
		}
		id := receiptID{Scope: p.ID, Principal: actor.ID, Kind: kind, Request: request}
		result, found, err := readTaskResultReceipt[storage.MemoryFileSyncResult](ctx, s, id, fingerprint)
		if err != nil {
			return zero, err
		}
		if found {
			if !validMemoryFileResult(kind, result) {
				return zero, errors.New("MongoDB memory file receipt contains invalid metadata")
			}
			return result, nil
		}
		if recoveryOnly {
			return zero, errMutationReceiptUnconfirmed
		}
		if err := s.usePlanContentKey(ctx, p.ID); err != nil {
			return zero, err
		}
		result, err = apply(ctx, &p, actor.ID)
		if err != nil {
			return zero, err
		}
		return result, saveTaskResultReceipt(ctx, s, id, fingerprint, result)
	})
}

// validMemoryFileResult rejects damaged or foreign command states before returning a replay.
func validMemoryFileResult(kind string, result storage.MemoryFileSyncResult) bool {
	head := result.Head
	if head.Version <= 0 || (head.Deleted && head.Digest != "") || (!head.Deleted && !storage.ValidSHA256(head.Digest)) {
		return false
	}
	switch result.State {
	case "applied", "unchanged":
		return kind == memoryFileSyncKind && result.ConflictID == "" && !head.Deleted
	case "conflict":
		return kind == memoryFileSyncKind && validMemoryFileConflictID(result.ConflictID)
	case "resolved":
		return kind == memoryFileResolveKind && validMemoryFileConflictID(result.ConflictID)
	default:
		return false
	}
}

// syncMemoryFile selects a versioned write, content-equivalent response, or conflict under the same project fence.
func (s *Store) syncMemoryFile(ctx context.Context, p *projectState, actor string, in storage.RuntimeMemoryFileSync) (storage.MemoryFileSyncResult, error) {
	head, current, err := s.openWorkspaceFile(ctx, p.ID, in.MemoryFileRef)
	if err != nil {
		return storage.MemoryFileSyncResult{}, err
	}
	if in.ExpectedVersion > head.Version {
		return storage.MemoryFileSyncResult{}, fault("CONFLICT", "The supplied memory file version has not been published.")
	}
	view := storage.FileMemoryHead(head.Version, head.Retired, current.Body)
	switch {
	case head.Version > head.Retired && current.Body == in.Body:
		return storage.MemoryFileSyncResult{State: "unchanged", Head: view}, nil
	case in.ExpectedVersion == head.Version && !view.Deleted:
		saved, err := s.appendWorkspaceFile(ctx, p, head, actor, in.Body)
		return storage.MemoryFileSyncResult{State: "applied", Head: storage.FileMemoryHead(saved.Version, head.Retired, saved.Body)}, err
	default:
		id, err := s.recordMemoryFileCandidate(ctx, p, actor, in, head.Version)
		return storage.MemoryFileSyncResult{State: "conflict", Head: view, ConflictID: id}, err
	}
}

// appendWorkspaceFile advances the immutable file history and emits the standard memory event.
func (s *Store) appendWorkspaceFile(ctx context.Context, p *projectState, head memoryHead, actor, body string) (storage.RuntimeMemoryRecord, error) {
	out, err := s.appendMemoryVersion(ctx, head, actor, body, p.LeaseClock)
	if err == nil {
		err = s.appendLeaseEvent(ctx, p, "", actor, "memory_saved", "")
	}
	return out, err
}
