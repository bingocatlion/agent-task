// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type MemoryRef = storage.MemoryRef

type MemoryDeleteInput struct {
	MemoryRef
	ExpectedVersion int    `json:"expected_version"`
	RequestID       string `json:"request_id"`
	ClaimToken      string `json:"claim_token,omitempty"`
	LeaseGeneration int64  `json:"lease_generation,omitempty"`
}

type MemoryDeletion = storage.MemoryDeletion

func normalizeMemoryRef(actor Actor, ref MemoryRef) (MemoryRef, error) {
	if err := projectAccess(actor, ref.Project); err != nil {
		return ref, err
	}
	if ref.Scope == "" {
		ref.Scope = "project"
	}
	switch ref.Scope {
	case "project", "task":
	case "agent":
		if ref.Owner == "" {
			ref.Owner = actor.ID
		}
		if !actor.Owner && ref.Owner != actor.ID {
			return ref, fault("FORBIDDEN", "This memory belongs to a different Agent.")
		}
	case "file":
		if err := ownerOnly(actor); err != nil {
			return ref, err
		}
	default:
		return ref, fault("VALIDATION", "Unknown memory scope.")
	}
	if !validMemoryKey(ref.Key) || ref.Version < 0 ||
		(ref.Scope == "task" && !validID(ref.TaskID)) || (ref.Scope != "task" && ref.TaskID != "") ||
		(ref.Scope == "agent" && !validID(ref.Owner)) || (ref.Scope != "agent" && ref.Owner != "") {
		return ref, fault("VALIDATION", "Invalid memory key, scope, or version.")
	}
	return ref, nil
}

func newMemory(ref MemoryRef) Memory {
	return Memory{MemoryQuery: MemoryQuery{Project: ref.Project, Scope: ref.Scope, TaskID: ref.TaskID, Key: ref.Key}, Owner: ref.Owner}
}

// readMemoryHead includes a prior version covered by the tombstone. This lets
// writers advance the existing version counter without reading it publicly.
func (s *Store) readMemoryHead(ctx context.Context, tx *sql.Tx, ref MemoryRef) (Memory, int, error) {
	out := newMemory(ref)
	row, retired, err := sqlite.ReadMemoryHead(ctx, tx, ref)
	if errors.Is(err, sql.ErrNoRows) {
		return out, 0, nil
	}
	out.Version, out.Author, out.Created = row.Version, row.Author, row.Created
	if err == nil && out.Version > retired {
		out.Body, err = s.decodeMemoryInTx(ctx, tx, row.MemoryRef, row.Ciphertext, row.Size)
	}
	return out, retired, err
}

func (s *Store) GetMemory(ctx context.Context, actor Actor, ref MemoryRef) (Memory, error) {
	ref, err := normalizeMemoryRef(actor, ref)
	if err != nil {
		return Memory{}, err
	}
	ctx = storage.WithMemoryCredentialOperation(ctx, ref, storage.CredentialMemoryRead)
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (Memory, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, actor, ref.Project); err != nil {
			return Memory{}, err
		}
		out, err := s.readVisibleMemory(ctx, tx, ref)
		if errors.Is(err, sql.ErrNoRows) {
			return Memory{}, fault("NOT_FOUND", "Memory version not found.")
		}
		return out, err
	})
}

func (s *Store) readVisibleMemory(ctx context.Context, tx *sql.Tx, ref MemoryRef) (Memory, error) {
	row, err := sqlite.ReadVisibleMemoryRevision(ctx, tx, ref)
	if err != nil {
		return Memory{}, err
	}
	out := newMemory(row.MemoryRef)
	out.Version, out.Author, out.Created = row.Version, row.Author, row.Created
	out.Body, err = s.decodeMemoryInTx(ctx, tx, row.MemoryRef, row.Ciphertext, row.Size)
	return out, err
}

func (s *Store) decodeMemoryInTx(ctx context.Context, tx *sql.Tx, ref MemoryRef, ciphertext []byte, size int) (string, error) {
	p, err := s.readContentProtection(ctx, tx)
	if err != nil {
		return "", err
	}
	return p.openMemoryBody(ref, ciphertext, size)
}

func (s *Store) DeleteMemory(ctx context.Context, actor Actor, in MemoryDeleteInput) (MemoryDeletion, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return MemoryDeletion{}, err
	}
	ref, err := normalizeMemoryRef(actor, in.MemoryRef)
	if err != nil {
		return MemoryDeletion{}, err
	}
	if in.Version != 0 || in.ExpectedVersion <= 0 || in.LeaseGeneration < 0 || !validID(in.RequestID) {
		return MemoryDeletion{}, fault("VALIDATION", "Supply an expected current version and a valid request ID.")
	}
	in.MemoryRef = ref
	ctx = storage.WithMemoryCredentialOperation(ctx, ref, storage.CredentialMemoryDelete)
	raw, err := json.Marshal(in)
	if err != nil {
		return MemoryDeletion{}, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "memory-delete", RequestID: in.RequestID}
	return executeTaskCommand(ctx, s, actor, key, raw, func(tx *sql.Tx, now int64) (MemoryDeletion, error) {
		return s.deleteMemoryInTx(ctx, tx, actor, in, now)
	})
}

func (s *Store) deleteMemoryInTx(ctx context.Context, tx *sql.Tx, actor Actor, in MemoryDeleteInput, now int64) (MemoryDeletion, error) {
	head, retired, err := s.readMemoryHead(ctx, tx, in.MemoryRef)
	if err != nil {
		return MemoryDeletion{}, err
	}
	if head.Version <= retired {
		return MemoryDeletion{}, fault("NOT_FOUND", "Memory not found.")
	}
	if !actor.Owner && head.Author != actor.ID {
		return MemoryDeletion{}, fault("FORBIDDEN", "Only the current author or Owner can delete this memory.")
	}
	if head.Version != in.ExpectedVersion {
		return MemoryDeletion{}, fault("CONFLICT", "Memory version changed.")
	}
	if in.Scope == "task" && !actor.Owner {
		lease := LeaseInput{Project: in.Project, TaskID: in.TaskID, ClaimToken: in.ClaimToken, LeaseGeneration: in.LeaseGeneration}
		if err := s.requireLease(ctx, tx, actor, lease, now); err != nil {
			return MemoryDeletion{}, err
		}
		if err := s.renew(ctx, tx, in.TaskID, actor.ID, now, PresenceInput{}); err != nil {
			return MemoryDeletion{}, err
		}
	}
	if err := sqlite.WriteMemoryTombstone(ctx, tx, in.MemoryRef, head.Version, actor.ID, now); err != nil {
		return MemoryDeletion{}, err
	}
	if err := event(ctx, tx, in.Project, in.TaskID, actor.ID, "memory_deleted", "", now); err != nil {
		return MemoryDeletion{}, err
	}
	return MemoryDeletion{MemoryRef: in.MemoryRef, ThroughVersion: head.Version, DeletedAt: time.UnixMilli(now).UTC()}, nil
}
