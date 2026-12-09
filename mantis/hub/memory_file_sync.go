// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type MemoryFileHead = storage.MemoryFileHead

type MemoryFileSyncInput struct {
	MemoryFileInput
	RequestID string `json:"request_id"`
}

type MemoryFileSyncResult = storage.MemoryFileSyncResult
type MemoryFileReceiptQuery = storage.MemoryFileReceiptQuery
type MemoryFileReceipt = storage.MemoryFileReceipt
type MemoryFileSyncReceiptQuery = MemoryFileReceiptQuery
type MemoryFileSyncReceipt = MemoryFileReceipt

func fileHead(head Memory, retired int) MemoryFileHead {
	return storage.FileMemoryHead(head.Version, retired, head.Body)
}

func (s *Store) GetMemoryFileHead(ctx context.Context, actor Actor, in MemoryFileRef) (MemoryFileHead, error) {
	ref, err := memoryFileReference(actor, in)
	if err != nil {
		return MemoryFileHead{}, err
	}
	if in.Version != 0 {
		return MemoryFileHead{}, fault("VALIDATION", "Omit version when reading the memory file head.")
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return MemoryFileHead{}, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (MemoryFileHead, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return MemoryFileHead{}, err
		}
		head, retired, err := s.readMemoryHead(ctx, tx, ref)
		return fileHead(head, retired), err
	})
}

func (s *Store) SyncMemoryFile(ctx context.Context, actor Actor, in MemoryFileSyncInput) (MemoryFileSyncResult, error) {
	ref, err := prepareMemoryFileSync(actor, in)
	if err != nil {
		return MemoryFileSyncResult{}, err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return MemoryFileSyncResult{}, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: storage.MemoryFileSyncKind, RequestID: in.RequestID}
	return executeTaskCommand(ctx, s, actor, key, payload, func(tx *sql.Tx, now int64) (MemoryFileSyncResult, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return MemoryFileSyncResult{}, err
		}
		return s.syncMemoryFileInTx(ctx, tx, actor, in, ref, now)
	})
}

func authorizeMemoryFileReceipt(actor Actor, in MemoryFileReceiptQuery, kind string) error {
	if err := ownerOnly(actor); err != nil {
		return err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return err
	}
	if !in.ValidFor(in.Project, kind) {
		return fault("VALIDATION", "Supply a project, original workspace file request ID and input SHA-256.")
	}
	return nil
}

func (s *Store) ReadMemoryFileSyncReceipt(ctx context.Context, actor Actor, in MemoryFileSyncReceiptQuery) (MemoryFileSyncReceipt, error) {
	return s.readMemoryFileReceipt(ctx, actor, in, storage.MemoryFileSyncKind)
}

func (s *Store) ReadMemoryFileResolutionReceipt(ctx context.Context, actor Actor, in MemoryFileReceiptQuery) (MemoryFileReceipt, error) {
	return s.readMemoryFileReceipt(ctx, actor, in, storage.MemoryFileResolveKind)
}

func (s *Store) readMemoryFileReceipt(ctx context.Context, actor Actor, in MemoryFileReceiptQuery, kind string) (MemoryFileReceipt, error) {
	if err := authorizeMemoryFileReceipt(actor, in, kind); err != nil {
		return MemoryFileReceipt{}, err
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (MemoryFileReceipt, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return MemoryFileReceipt{}, err
		}
		return in.Read(ctx, sqlite.Receipts(tx), actor.ID, kind)
	})
}

func prepareMemoryFileSync(actor Actor, in MemoryFileSyncInput) (MemoryRef, error) {
	ref, err := memoryFileReference(actor, in.MemoryFileRef)
	if err != nil {
		return MemoryRef{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return MemoryRef{}, err
	}
	if in.Version != 0 || in.ExpectedVersion == nil || *in.ExpectedVersion < 0 || !validID(in.RequestID) ||
		!utf8.ValidString(in.Content) || len(in.Content) > maxMemoryBytes {
		return MemoryRef{}, fault("VALIDATION", "Supply an expected version, request ID and a supported UTF-8 file.")
	}
	return ref, nil
}

func (s *Store) syncMemoryFileInTx(ctx context.Context, tx *sql.Tx, actor Actor, in MemoryFileSyncInput, ref MemoryRef, now int64) (MemoryFileSyncResult, error) {
	head, retired, err := s.readMemoryHead(ctx, tx, ref)
	if err != nil {
		return MemoryFileSyncResult{}, err
	}
	expected := *in.ExpectedVersion
	if expected > head.Version {
		return MemoryFileSyncResult{}, fault("CONFLICT", "The supplied memory file version has not been published.")
	}
	body := sanitizeMemory(in.Content)
	current := fileHead(head, retired)
	switch {
	case head.Version > retired && head.Body == body:
		return MemoryFileSyncResult{State: "unchanged", Head: current}, nil
	case expected == head.Version && !current.Deleted:
		saved, err := s.appendMemoryVersion(ctx, tx, ref, actor.ID, body, head.Version+1, now)
		return MemoryFileSyncResult{State: "applied", Head: fileHead(saved, retired)}, err
	default:
		id, err := s.recordMemoryFileConflict(ctx, tx, actor, in.MemoryFileRef, expected, head.Version, body, now)
		return MemoryFileSyncResult{State: "conflict", Head: current, ConflictID: id}, err
	}
}

func (s *Store) recordMemoryFileConflict(ctx context.Context, tx *sql.Tx, actor Actor, ref MemoryFileRef, base, observed int, body string, now int64) (string, error) {
	digest := hash(body)
	id := storage.FileMemoryConflictID(ref, base, observed, digest)
	p, err := s.memoryContentWriter(ctx, tx)
	if err != nil {
		return "", err
	}
	row := storage.RuntimeMemoryFileConflict{MemoryFileRef: ref, ID: id, BaseVersion: base, ObservedVersion: observed,
		Incoming: body, IncomingDigest: digest, CreatedAt: time.UnixMilli(now).UTC(), CreatedBy: actor.ID}
	ciphertext, err := p.sealMemoryCandidate(runtimeMemoryFileConflict(row))
	if err != nil {
		return "", err
	}
	inserted, err := sqlite.InsertMemoryFileConflict(ctx, tx, row, ciphertext)
	if err != nil {
		return "", err
	}
	if inserted {
		err = event(ctx, tx, ref.Project, "", actor.ID, "memory_file_conflict", id, now)
	}
	return id, err
}
