// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func validRuntimeFile(key storage.ProjectKey, file storage.MemoryFileRef) bool {
	return file.Project == key.Project && identifier.MatchString(file.Machine) && file.ValidPath()
}

func runtimeFileReader(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token string) error {
	actor, _, err := runtimeProjectReader(ctx, tx, key, token)
	if err != nil {
		return err
	}
	return checkRuntimeMemoryOwner(actor, storage.MemoryRef{Scope: "file"})
}

func (s *Schema) ReadRuntimeMemoryFileHead(ctx context.Context, key storage.ProjectKey, token string, file storage.MemoryFileRef) (storage.MemoryFileHead, error) {
	if !validRuntimeFile(key, file) || file.Version != 0 {
		return storage.MemoryFileHead{}, claimFault("VALIDATION", "Supply a supported backup path without a version.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	var out storage.MemoryFileHead
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if err := runtimeFileReader(ctx, tx, key, token); err != nil {
			return err
		}
		ref := file.Address()
		head, retired, err := readRuntimeMemoryHead(ctx, tx, key, ref)
		if err != nil {
			return err
		}
		if head.Version > retired {
			keys, err := s.runtimePlanKeys(ctx, tx, key, false)
			if err != nil {
				return err
			}
			if err := head.open(keys); err != nil {
				return err
			}
		}
		out = storage.FileMemoryHead(head.Version, retired, head.Body)
		return nil
	})
	return out, err
}

func (s *Schema) SyncRuntimeMemoryFile(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeMemoryFileSync) (storage.MemoryFileSyncResult, error) {
	return s.syncRuntimeMemoryFileOn(ctx, s.pool, key, token, in)
}

func (s *Schema) syncRuntimeMemoryFileOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string, in storage.RuntimeMemoryFileSync) (storage.MemoryFileSyncResult, error) {
	if !validRuntimeFile(key, in.MemoryFileRef) || in.Version != 0 || in.ExpectedVersion < 0 || !identifier.MatchString(in.RequestID) ||
		len(in.Fingerprint) != 64 || !utf8.ValidString(in.Body) || len(in.Body) > 256*1024 {
		return storage.MemoryFileSyncResult{}, claimFault("VALIDATION", "Supply an expected version, request ID and a supported UTF-8 file.")
	}
	return s.memoryFileCommand(ctx, writer, key, token, storage.MemoryFileSyncKind, in.RequestID, in.Fingerprint,
		func(tx pgx.Tx, keys runtimePlanKeys, actor string, now time.Time) (storage.MemoryFileSyncResult, error) {
			return syncRuntimeMemoryFile(ctx, tx, keys, key, in, actor, now)
		})
}

func (s *Schema) ReadRuntimeMemoryFileSyncReceipt(ctx context.Context, key storage.ProjectKey, token string,
	in storage.MemoryFileSyncReceiptQuery,
) (storage.MemoryFileSyncReceipt, error) {
	if !in.ValidFor(key.Project) {
		return storage.MemoryFileSyncReceipt{}, claimFault("VALIDATION", "Supply the original memory synchronization coordinates.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	var out storage.MemoryFileSyncReceipt
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, _, err := runtimeProjectReader(ctx, tx, key, token)
		if err != nil {
			return err
		}
		if err := checkRuntimeMemoryOwner(actor, storage.MemoryRef{Scope: "file"}); err != nil {
			return err
		}
		out, err = in.Read(ctx, commandReceipts{tx: tx, tenant: key.Tenant}, actor.ID)
		return err
	})
	return out, err
}

func (s *Schema) memoryFileCommand(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token, kind, requestID, fingerprint string,
	apply func(pgx.Tx, runtimePlanKeys, string, time.Time) (storage.MemoryFileSyncResult, error)) (storage.MemoryFileSyncResult, error) {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	receiptKey := func(actor string) storage.CommandKey {
		return storage.CommandKey{Project: key.Project, Principal: actor, Kind: kind, RequestID: requestID}
	}
	var out storage.MemoryFileSyncResult
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, now, err := lockRuntimeMemoryWrite(ctx, tx, key, token, storage.MemoryRef{Scope: "file"})
		if err != nil {
			return err
		}
		receipts := commandReceipts{tx: tx, tenant: key.Tenant}
		command := receiptKey(actor.ID)
		var found bool
		out, found, err = findJSONCommandReceipt[storage.MemoryFileSyncResult](ctx, receipts, command, fingerprint)
		if err != nil || found {
			return err
		}
		keys, err := s.runtimePlanKeys(ctx, tx, key, true)
		if err != nil {
			return err
		}
		out, err = apply(tx, keys, actor.ID, now)
		if err != nil {
			return err
		}
		body, err := json.Marshal(out)
		if err != nil {
			return err
		}
		return receipts.Save(ctx, command, storage.Receipt{Fingerprint: fingerprint, Body: body})
	})
	return recoverTaskCommandReceipt(ctx, s.pool, requestID, out, err, func(tx pgx.Tx) (storage.MemoryFileSyncResult, error) {
		actor, _, err := lockRuntimeMemoryWrite(ctx, tx, key, token, storage.MemoryRef{Scope: "file"})
		if err != nil {
			return storage.MemoryFileSyncResult{}, err
		}
		return requireTaskCommandReceipt(findJSONCommandReceipt[storage.MemoryFileSyncResult](ctx, commandReceipts{tx, key.Tenant}, receiptKey(actor.ID), fingerprint))
	})
}

func syncRuntimeMemoryFile(ctx context.Context, tx pgx.Tx, keys runtimePlanKeys, key storage.ProjectKey, in storage.RuntimeMemoryFileSync,
	actor string, now time.Time) (storage.MemoryFileSyncResult, error) {
	ref := in.Address()
	head, retired, err := openedRuntimeMemoryHead(ctx, tx, keys, key, ref)
	if err != nil {
		return storage.MemoryFileSyncResult{}, err
	}
	if in.ExpectedVersion > head.Version {
		return storage.MemoryFileSyncResult{}, claimFault("CONFLICT", "The supplied memory file version has not been published.")
	}
	current := storage.FileMemoryHead(head.Version, retired, head.Body)
	switch {
	case head.Version > retired && head.Body == in.Body:
		return storage.MemoryFileSyncResult{State: "unchanged", Head: current}, nil
	case in.ExpectedVersion == head.Version && !current.Deleted:
		saved, err := appendRuntimeMemory(ctx, tx, keys, key, ref, actor, in.Body, head.Version+1, now)
		return storage.MemoryFileSyncResult{State: "applied", Head: storage.FileMemoryHead(saved.Version, retired, saved.Body)}, err
	default:
		id, err := recordRuntimeMemoryFileConflict(ctx, tx, keys, key, in, head.Version, actor, now)
		return storage.MemoryFileSyncResult{State: "conflict", Head: current, ConflictID: id}, err
	}
}

func openedRuntimeMemoryHead(ctx context.Context, tx pgx.Tx, keys runtimePlanKeys, key storage.ProjectKey, ref storage.MemoryRef) (runtimeMemoryRow, int, error) {
	head, retired, err := readRuntimeMemoryHead(ctx, tx, key, ref)
	if err == nil && head.Version > retired {
		err = head.open(keys)
	}
	return head, retired, err
}

func memoryCandidateBinding(file storage.MemoryFileRef, id string, base, observed int, digest string) []string {
	return []string{"memory-file-candidate", file.Machine, file.LogicalPath, id, strconv.Itoa(base), strconv.Itoa(observed), digest}
}

func recordRuntimeMemoryFileConflict(ctx context.Context, tx pgx.Tx, keys runtimePlanKeys, key storage.ProjectKey, in storage.RuntimeMemoryFileSync,
	observed int, actor string, now time.Time) (string, error) {
	digest := credentialDigest(in.Body)
	id := storage.FileMemoryConflictID(in.MemoryFileRef, in.ExpectedVersion, observed, digest)
	ciphertext, err := keys.seal([]byte(in.Body), memoryCandidateBinding(in.MemoryFileRef, id, in.ExpectedVersion, observed, digest)...)
	if err != nil {
		return "", err
	}
	inserted, err := tx.Exec(ctx, `INSERT INTO mantis.memory_file_conflicts
		(tenant_id,project_id,id,machine,logical_path,base_version,observed_version,incoming_body,incoming_digest,created_at,created_by,bound_base_version)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,(SELECT version FROM mantis.memory_entries
			WHERE tenant_id=$1 AND project_id=$2 AND scope='file' AND task_id='' AND owner_id='' AND memory_key=$4||'/'||$5 AND version=$6))
		ON CONFLICT(tenant_id,project_id,id) DO NOTHING`,
		key.Tenant, key.Project, id, in.Machine, in.LogicalPath, in.ExpectedVersion, observed, ciphertext, digest, now, actor)
	if err == nil && inserted.RowsAffected() != 0 {
		_, err = appendTaskEvent(ctx, tx, key, "", actor, "memory_file_conflict", id, now)
	}
	return id, err
}
