// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) DeleteRuntimeMemory(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeMemoryDelete) (storage.MemoryDeletion, error) {
	return s.deleteRuntimeMemoryOn(ctx, s.pool, key, token, in)
}

func (s *Schema) deleteRuntimeMemoryOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string, in storage.RuntimeMemoryDelete) (storage.MemoryDeletion, error) {
	var out storage.MemoryDeletion
	if err := validateRuntimeMemoryRef(key, in.MemoryRef); err != nil {
		return out, err
	}
	if in.Version != 0 || in.ExpectedVersion <= 0 || in.LeaseGeneration < 0 || !identifier.MatchString(in.RequestID) || len(in.InputSHA256) != 64 {
		return out, claimFault("VALIDATION", "Supply an expected current version and a valid request ID.")
	}
	ctx = storage.WithMemoryCredentialOperation(ctx, in.MemoryRef, storage.CredentialMemoryDelete)
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, now, err := lockRuntimeMemoryWrite(ctx, tx, key, token, in.MemoryRef)
		if err != nil {
			return err
		}
		receipts := commandReceipts{tx: tx, tenant: key.Tenant}
		command := memoryDeletionReceiptKey(key, actor, in)
		var found bool
		out, found, err = findJSONCommandReceipt[storage.MemoryDeletion](ctx, receipts, command, in.InputSHA256)
		if err != nil || found {
			return err
		}
		out, err = deleteRuntimeMemoryInTx(ctx, tx, key, actor, in, now)
		if err != nil {
			return err
		}
		body, err := json.Marshal(out)
		if err != nil {
			return err
		}
		return receipts.Save(ctx, command, storage.Receipt{Fingerprint: in.InputSHA256, Body: body})
	})
	return recoverTaskCommandReceipt(ctx, s.pool, in.RequestID, out, err, func(tx pgx.Tx) (storage.MemoryDeletion, error) {
		actor, _, err := lockRuntimeMemoryWrite(ctx, tx, key, token, in.MemoryRef)
		if err != nil {
			return storage.MemoryDeletion{}, err
		}
		command := memoryDeletionReceiptKey(key, actor, in)
		return requireTaskCommandReceipt(findJSONCommandReceipt[storage.MemoryDeletion](ctx, commandReceipts{tx, key.Tenant}, command, in.InputSHA256))
	})
}

func memoryDeletionReceiptKey(key storage.ProjectKey, actor storage.RuntimeActor, in storage.RuntimeMemoryDelete) storage.CommandKey {
	return storage.CommandKey{Project: key.Project, Principal: actor.ID, Kind: "memory-delete", RequestID: in.RequestID}
}

func deleteRuntimeMemoryInTx(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor storage.RuntimeActor, in storage.RuntimeMemoryDelete, now time.Time) (storage.MemoryDeletion, error) {
	head, retired, err := readRuntimeMemoryHead(ctx, tx, key, in.MemoryRef)
	if err != nil {
		return storage.MemoryDeletion{}, err
	}
	if head.Version <= retired {
		return storage.MemoryDeletion{}, claimFault("NOT_FOUND", "Memory not found.")
	}
	if !actor.Owner && head.Author != actor.ID {
		return storage.MemoryDeletion{}, claimFault("FORBIDDEN", "Only the current author or Owner can delete this memory.")
	}
	if head.Version != in.ExpectedVersion {
		return storage.MemoryDeletion{}, claimFault("CONFLICT", "Memory version changed.")
	}
	if err := requireRuntimeMemoryTask(ctx, tx, key, actor, in.MemoryRef, in.ClaimToken, in.LeaseGeneration, now); err != nil {
		return storage.MemoryDeletion{}, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO mantis.memory_tombstones(tenant_id,project_id,scope,task_id,owner_id,memory_key,through_version,deleted_by,deleted_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(tenant_id,project_id,scope,task_id,owner_id,memory_key)
		DO UPDATE SET through_version=excluded.through_version,deleted_by=excluded.deleted_by,deleted_at=excluded.deleted_at`,
		key.Tenant, key.Project, in.Scope, in.TaskID, in.Owner, in.Key, head.Version, actor.ID, now)
	if err != nil {
		return storage.MemoryDeletion{}, err
	}
	_, err = appendTaskEvent(ctx, tx, key, in.TaskID, actor.ID, "memory_deleted", "", now)
	return storage.MemoryDeletion{MemoryRef: in.MemoryRef, ThroughVersion: head.Version, DeletedAt: now}, err
}
