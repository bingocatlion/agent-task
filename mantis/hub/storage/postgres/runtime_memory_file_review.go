// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) ListRuntimeMemoryFileConflicts(ctx context.Context, key storage.ProjectKey, token, machine, after string) (storage.RuntimeMemoryFileConflicts, error) {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	var out storage.RuntimeMemoryFileConflicts
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		out = storage.RuntimeMemoryFileConflicts{Items: []storage.RuntimeMemoryFileConflict{}}
		if err := runtimeFileReader(ctx, tx, key, token); err != nil {
			return err
		}
		const limit = 100
		rows, err := tx.Query(ctx, `SELECT id,machine,logical_path,base_version,observed_version,created_at
			FROM mantis.memory_file_conflicts WHERE tenant_id=$1 AND project_id=$2 AND id>$3
			AND resolution='' AND ($4='' OR machine=$4) ORDER BY id LIMIT $5`, key.Tenant, key.Project, after, machine, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			if len(out.Items) == limit {
				out.NextAfterID = out.Items[limit-1].ID
				break
			}
			item := storage.RuntimeMemoryFileConflict{MemoryFileRef: storage.MemoryFileRef{Project: key.Project}}
			if err := rows.Scan(&item.ID, &item.Machine, &item.LogicalPath, &item.BaseVersion, &item.ObservedVersion, &item.CreatedAt); err != nil {
				return err
			}
			item.CreatedAt = item.CreatedAt.UTC()
			out.Items = append(out.Items, item)
		}
		return rows.Err()
	})
	return out, err
}

func readRuntimeMemoryFileConflict(ctx context.Context, tx pgx.Tx, keys runtimePlanKeys, key storage.ProjectKey, id string) (storage.RuntimeMemoryFileConflict, error) {
	out := storage.RuntimeMemoryFileConflict{MemoryFileRef: storage.MemoryFileRef{Project: key.Project}, ID: id}
	var ciphertext []byte
	err := tx.QueryRow(ctx, `SELECT machine,logical_path,base_version,observed_version,incoming_body,incoming_digest,created_at,created_by,
		resolution,COALESCE(resolved_version,0),COALESCE(resolved_by,''),resolved_at
		FROM mantis.memory_file_conflicts WHERE tenant_id=$1 AND project_id=$2 AND id=$3`, key.Tenant, key.Project, id).
		Scan(&out.Machine, &out.LogicalPath, &out.BaseVersion, &out.ObservedVersion, &ciphertext, &out.IncomingDigest,
			&out.CreatedAt, &out.CreatedBy, &out.Resolution, &out.ResolvedVersion, &out.ResolvedBy, &out.ResolvedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, claimFault("NOT_FOUND", "Memory file conflict not found.")
	}
	if err != nil {
		return out, err
	}
	body, err := keys.open(ciphertext, memoryCandidateBinding(out.MemoryFileRef, out.ID, out.BaseVersion, out.ObservedVersion, out.IncomingDigest)...)
	if err != nil {
		return out, err
	}
	out.Incoming = string(body)
	if credentialDigest(out.Incoming) != out.IncomingDigest {
		return out, errors.New("memory file candidate digest did not match")
	}
	out.CreatedAt = out.CreatedAt.UTC()
	if out.ResolvedAt != nil {
		at := out.ResolvedAt.UTC()
		out.ResolvedAt = &at
	}
	return out, nil
}

func (s *Schema) ReadRuntimeMemoryFileConflict(ctx context.Context, key storage.ProjectKey, token, id string) (storage.RuntimeMemoryFileConflict, error) {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	var out storage.RuntimeMemoryFileConflict
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if err := runtimeFileReader(ctx, tx, key, token); err != nil {
			return err
		}
		keys, err := s.runtimePlanKeys(ctx, tx, key, false)
		if err != nil {
			return err
		}
		out, err = readRuntimeMemoryFileConflict(ctx, tx, keys, key, id)
		if err != nil {
			return err
		}
		ref := out.Address()
		head, retired, err := openedRuntimeMemoryHead(ctx, tx, keys, key, ref)
		if err != nil {
			return err
		}
		out.Head = storage.FileMemoryHead(head.Version, retired, head.Body)
		if head.Version > retired {
			out.Current = &head.RuntimeMemoryRecord
		}
		out.Base, err = readRuntimeMemoryFileVersion(ctx, tx, keys, key, ref, out.BaseVersion, retired)
		if err != nil {
			return err
		}
		out.Observed, err = readRuntimeMemoryFileVersion(ctx, tx, keys, key, ref, out.ObservedVersion, retired)
		return err
	})
	return out, err
}

func readRuntimeMemoryFileVersion(ctx context.Context, tx pgx.Tx, keys runtimePlanKeys, key storage.ProjectKey, ref storage.MemoryRef, version, retired int) (*storage.RuntimeMemoryRecord, error) {
	if version <= retired {
		return nil, nil
	}
	ref.Version = version
	row, err := selectRuntimeMemory(ctx, tx, key, ref)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := row.open(keys); err != nil {
		return nil, err
	}
	return &row.RuntimeMemoryRecord, nil
}

func (s *Schema) ResolveRuntimeMemoryFileConflict(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeMemoryFileResolution) (storage.MemoryFileSyncResult, error) {
	return s.resolveRuntimeMemoryFileConflictOn(ctx, s.pool, key, token, in)
}

func (s *Schema) resolveRuntimeMemoryFileConflictOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string, in storage.RuntimeMemoryFileResolution) (storage.MemoryFileSyncResult, error) {
	if !identifier.MatchString(in.ConflictID) || in.ExpectedVersion <= 0 || !identifier.MatchString(in.RequestID) ||
		len(in.Fingerprint) != 64 || !utf8.ValidString(in.Body) || len(in.Body) > 256*1024 {
		return storage.MemoryFileSyncResult{}, claimFault("VALIDATION", "Supply a conflict ID, expected version and request ID for the decision.")
	}
	return s.memoryFileCommand(ctx, writer, key, token, "memory-file-resolve", in.RequestID, in.Fingerprint,
		func(tx pgx.Tx, keys runtimePlanKeys, actor string, now time.Time) (storage.MemoryFileSyncResult, error) {
			return resolveRuntimeMemoryFile(ctx, tx, keys, key, in, actor, now)
		})
}

func resolveRuntimeMemoryFile(ctx context.Context, tx pgx.Tx, keys runtimePlanKeys, key storage.ProjectKey, in storage.RuntimeMemoryFileResolution,
	actor string, now time.Time) (storage.MemoryFileSyncResult, error) {
	conflict, err := readRuntimeMemoryFileConflict(ctx, tx, keys, key, in.ConflictID)
	if err != nil {
		return storage.MemoryFileSyncResult{}, err
	}
	if conflict.Resolution != "" {
		return storage.MemoryFileSyncResult{}, claimFault("CONFLICT", "This memory file conflict has already been resolved.")
	}
	ref := conflict.Address()
	head, retired, err := openedRuntimeMemoryHead(ctx, tx, keys, key, ref)
	if err != nil {
		return storage.MemoryFileSyncResult{}, err
	}
	if head.Version != in.ExpectedVersion || storage.FileMemoryHead(head.Version, retired, head.Body).Deleted != in.ExpectedDeleted {
		return storage.MemoryFileSyncResult{}, claimFault("CONFLICT", "The memory file changed. Review the current version before deciding.")
	}
	switch in.Resolution {
	case "current":
	case "incoming", "merged":
		body := conflict.Incoming
		if in.Resolution == "merged" {
			body = in.Body
		}
		if head.Version <= retired || body != head.Body {
			saved, err := appendRuntimeMemory(ctx, tx, keys, key, ref, actor, body, head.Version+1, now)
			if err != nil {
				return storage.MemoryFileSyncResult{}, err
			}
			head.RuntimeMemoryRecord = saved
		}
	default:
		return storage.MemoryFileSyncResult{}, claimFault("VALIDATION", "Choose current, incoming or merged.")
	}
	_, err = tx.Exec(ctx, `UPDATE mantis.memory_file_conflicts SET resolution=$4,resolved_version=$5,resolved_at=$6,resolved_by=$7
		WHERE tenant_id=$1 AND project_id=$2 AND id=$3`, key.Tenant, key.Project, in.ConflictID, in.Resolution, head.Version, now, actor)
	if err != nil {
		return storage.MemoryFileSyncResult{}, err
	}
	_, err = appendTaskEvent(ctx, tx, key, "", actor, "memory_file_conflict_resolved", in.ConflictID, now)
	return storage.MemoryFileSyncResult{State: "resolved", Head: storage.FileMemoryHead(head.Version, retired, head.Body), ConflictID: in.ConflictID}, err
}
