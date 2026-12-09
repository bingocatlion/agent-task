// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type MemoryFileConflictRef struct {
	Project    string `json:"project"`
	ConflictID string `json:"conflict_id"`
}

type MemoryFileConflict struct {
	MemoryFileConflictRef
	Machine         string         `json:"machine"`
	LogicalPath     string         `json:"logical_path"`
	BaseVersion     int            `json:"base_version"`
	ObservedVersion int            `json:"observed_version"`
	Base            *Memory        `json:"base,omitempty"`
	Observed        *Memory        `json:"observed,omitempty"`
	Current         *Memory        `json:"current,omitempty"`
	Head            MemoryFileHead `json:"head"`
	Incoming        string         `json:"incoming"`
	IncomingDigest  string         `json:"incoming_digest"`
	CreatedBy       string         `json:"created_by"`
	CreatedAt       time.Time      `json:"created_at"`
	Resolution      string         `json:"resolution,omitempty"`
	ResolvedVersion int            `json:"resolved_version,omitempty"`
	ResolvedBy      string         `json:"resolved_by,omitempty"`
	ResolvedAt      *time.Time     `json:"resolved_at,omitempty"`
}

type MemoryFileResolutionInput struct {
	MemoryFileConflictRef
	ExpectedVersion int     `json:"expected_version"`
	ExpectedDeleted bool    `json:"expected_deleted,omitempty"`
	RequestID       string  `json:"request_id"`
	Resolution      string  `json:"resolution"`
	Content         *string `json:"content,omitempty"`
}

type MemoryFileConflictsQuery struct {
	Project string `json:"project"`
	Machine string `json:"machine,omitempty"`
	AfterID string `json:"after_id,omitempty"`
}

type MemoryFileConflictSummary struct {
	MemoryFileConflictRef
	Machine         string    `json:"machine"`
	LogicalPath     string    `json:"logical_path"`
	BaseVersion     int       `json:"base_version"`
	ObservedVersion int       `json:"observed_version"`
	CreatedAt       time.Time `json:"created_at"`
}

type MemoryFileConflictPage struct {
	Items       []MemoryFileConflictSummary `json:"items"`
	NextAfterID string                      `json:"next_after_id,omitempty"`
}

func runtimeMemoryFileConflictPage(rows storage.RuntimeMemoryFileConflicts) MemoryFileConflictPage {
	out := MemoryFileConflictPage{Items: make([]MemoryFileConflictSummary, 0, len(rows.Items)), NextAfterID: rows.NextAfterID}
	for _, row := range rows.Items {
		out.Items = append(out.Items, MemoryFileConflictSummary{
			MemoryFileConflictRef: MemoryFileConflictRef{Project: row.Project, ConflictID: row.ID},
			Machine:               row.Machine, LogicalPath: row.LogicalPath, BaseVersion: row.BaseVersion,
			ObservedVersion: row.ObservedVersion, CreatedAt: row.CreatedAt,
		})
	}
	return out
}

func runtimeMemoryFileConflict(row storage.RuntimeMemoryFileConflict) MemoryFileConflict {
	return MemoryFileConflict{
		MemoryFileConflictRef: MemoryFileConflictRef{Project: row.Project, ConflictID: row.ID}, Machine: row.Machine, LogicalPath: row.LogicalPath, BaseVersion: row.BaseVersion,
		ObservedVersion: row.ObservedVersion, Base: optionalRuntimeMemory(row.Base), Observed: optionalRuntimeMemory(row.Observed),
		Current: optionalRuntimeMemory(row.Current), Head: row.Head, Incoming: row.Incoming, IncomingDigest: row.IncomingDigest,
		CreatedBy: row.CreatedBy, CreatedAt: row.CreatedAt, Resolution: row.Resolution, ResolvedVersion: row.ResolvedVersion,
		ResolvedBy: row.ResolvedBy, ResolvedAt: row.ResolvedAt,
	}
}

func optionalRuntimeMemory(row *storage.RuntimeMemoryRecord) *Memory {
	if row == nil {
		return nil
	}
	out := runtimeMemory(*row)
	return &out
}

func (s *Store) ListMemoryFileConflicts(ctx context.Context, actor Actor, in MemoryFileConflictsQuery) (MemoryFileConflictPage, error) {
	if err := ownerOnly(actor); err != nil {
		return MemoryFileConflictPage{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return MemoryFileConflictPage{}, err
	}
	if (in.Machine != "" && !validID(in.Machine)) || (in.AfterID != "" && !validID(in.AfterID)) {
		return MemoryFileConflictPage{}, fault("VALIDATION", "Invalid machine or cursor for memory file conflicts.")
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (MemoryFileConflictPage, error) {
		if err := requireProject(ctx, tx, in.Project); err != nil {
			return MemoryFileConflictPage{}, err
		}
		page, err := sqlite.ListMemoryFileConflicts(ctx, tx, in.Project, in.Machine, in.AfterID)
		if err != nil {
			return MemoryFileConflictPage{}, err
		}
		return runtimeMemoryFileConflictPage(page), nil
	})
}

func (ref MemoryFileConflictRef) authorize(actor Actor) error {
	if err := ownerOnly(actor); err != nil {
		return err
	}
	if !validID(ref.ConflictID) {
		return fault("VALIDATION", "Supply a valid memory file conflict ID.")
	}
	return projectAccess(actor, ref.Project)
}

func (s *Store) readMemoryFileConflict(ctx context.Context, tx *sql.Tx, in MemoryFileConflictRef) (MemoryFileConflict, error) {
	row, ciphertext, err := sqlite.ReadMemoryFileConflict(ctx, tx, in.Project, in.ConflictID)
	out := runtimeMemoryFileConflict(row)
	if errors.Is(err, sql.ErrNoRows) {
		return out, fault("NOT_FOUND", "Memory file conflict not found.")
	}
	if err != nil {
		return out, err
	}
	p, err := s.readContentProtection(ctx, tx)
	if err != nil {
		return out, err
	}
	out.Incoming, err = p.openMemoryCandidate(out, ciphertext)
	return out, err
}

func (c MemoryFileConflict) memoryRef() MemoryRef {
	return MemoryRef{Project: c.Project, Scope: "file", Key: c.Machine + "/" + c.LogicalPath}
}

func (s *Store) readConflictVersion(ctx context.Context, tx *sql.Tx, ref MemoryRef, version, retired int) (*Memory, error) {
	if version <= retired {
		return nil, nil
	}
	ref.Version = version
	value, err := s.readVisibleMemory(ctx, tx, ref)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &value, err
}

func (s *Store) GetMemoryFileConflict(ctx context.Context, actor Actor, in MemoryFileConflictRef) (MemoryFileConflict, error) {
	if err := in.authorize(actor); err != nil {
		return MemoryFileConflict{}, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (MemoryFileConflict, error) {
		out, err := s.readMemoryFileConflict(ctx, tx, in)
		if err != nil {
			return out, err
		}
		ref := out.memoryRef()
		head, retired, err := s.readMemoryHead(ctx, tx, ref)
		if err != nil {
			return out, err
		}
		out.Head = fileHead(head, retired)
		if head.Version > retired {
			out.Current = &head
		}
		out.Base, err = s.readConflictVersion(ctx, tx, ref, out.BaseVersion, retired)
		if err != nil {
			return out, err
		}
		out.Observed, err = s.readConflictVersion(ctx, tx, ref, out.ObservedVersion, retired)
		return out, err
	})
}

func (s *Store) ResolveMemoryFileConflict(ctx context.Context, actor Actor, in MemoryFileResolutionInput) (MemoryFileSyncResult, error) {
	if err := validateMemoryFileResolution(actor, in); err != nil {
		return MemoryFileSyncResult{}, err
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return MemoryFileSyncResult{}, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: storage.MemoryFileResolveKind, RequestID: in.RequestID}
	return executeTaskCommand(ctx, s, actor, key, payload, func(tx *sql.Tx, now int64) (MemoryFileSyncResult, error) {
		return s.resolveMemoryFileInTx(ctx, tx, actor, in, now)
	})
}

func validateMemoryFileResolution(actor Actor, in MemoryFileResolutionInput) error {
	if err := in.MemoryFileConflictRef.authorize(actor); err != nil {
		return err
	}
	if in.ExpectedVersion <= 0 || !validID(in.RequestID) {
		return fault("VALIDATION", "Supply an expected version and a request ID for the decision.")
	}
	switch in.Resolution {
	case "current", "incoming":
		if in.Content != nil {
			return fault("VALIDATION", "Only a merged decision accepts file content.")
		}
	case "merged":
		if in.Content == nil || !utf8.ValidString(*in.Content) || len(*in.Content) > maxMemoryBytes {
			return fault("VALIDATION", "Supply UTF-8 content for a merged decision.")
		}
	default:
		return fault("VALIDATION", "Choose current, incoming or merged.")
	}
	return nil
}

func (s *Store) resolveMemoryFileInTx(ctx context.Context, tx *sql.Tx, actor Actor, in MemoryFileResolutionInput, now int64) (MemoryFileSyncResult, error) {
	conflict, err := s.readMemoryFileConflict(ctx, tx, in.MemoryFileConflictRef)
	if err != nil {
		return MemoryFileSyncResult{}, err
	}
	if conflict.Resolution != "" {
		return MemoryFileSyncResult{}, fault("CONFLICT", "This memory file conflict has already been resolved.")
	}
	ref := conflict.memoryRef()
	head, retired, err := s.readMemoryHead(ctx, tx, ref)
	if err != nil {
		return MemoryFileSyncResult{}, err
	}
	if head.Version != in.ExpectedVersion || fileHead(head, retired).Deleted != in.ExpectedDeleted {
		return MemoryFileSyncResult{}, fault("CONFLICT", "The memory file changed. Review the current version before deciding.")
	}
	if in.Resolution != "current" {
		body := conflict.Incoming
		if in.Resolution == "merged" {
			body = sanitizeMemory(*in.Content)
		}
		if head.Version <= retired || body != head.Body {
			head, err = s.appendMemoryVersion(ctx, tx, ref, actor.ID, body, head.Version+1, now)
			if err != nil {
				return MemoryFileSyncResult{}, err
			}
		}
	}
	if err := sqlite.ResolveMemoryFileConflict(ctx, tx, in.Project, in.ConflictID, in.Resolution, actor.ID, head.Version, now); err != nil {
		return MemoryFileSyncResult{}, err
	}
	if err := event(ctx, tx, in.Project, "", actor.ID, "memory_file_conflict_resolved", in.ConflictID, now); err != nil {
		return MemoryFileSyncResult{}, err
	}
	return MemoryFileSyncResult{State: "resolved", Head: fileHead(head, retired), ConflictID: in.ConflictID}, nil
}
