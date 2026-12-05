// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

type archivedMemoryFilePin struct {
	ID       memoryRevisionID `bson:"_id"`
	PinnedBy string           `bson:"pinned_by"`
	PinnedAt time.Time        `bson:"pinned_at"`
}

type archivedMemoryFileConflict struct {
	memoryFileConflict
	boundBase *int
}

func (rows *mongoArchiveRows) projectMemoryFiles(ctx context.Context, image *RuntimeArchive) error {
	for id, pin := range rows.memoryFilePins {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, found := rows.memoryRevisions[id]; !found || id.Memory.Scope != "file" {
			return errors.New("MongoDB archive file pin has no retained revision")
		}
		if pin.PinnedBy != "" || !pin.PinnedAt.IsZero() {
			actor, found := rows.agents[agentID{Tenant: rows.tenant, Actor: pin.PinnedBy}]
			if !found || !actor.Owner || pin.PinnedAt.IsZero() {
				return errors.New("MongoDB archive file pin has invalid provenance")
			}
		}
		image.memoryFilePins = append(image.memoryFilePins, pin)
	}
	ids := slices.SortedFunc(maps.Keys(rows.memoryFileConflicts), func(a, b memoryFileConflictID) int {
		return cmp.Or(cmp.Compare(a.Project.Project, b.Project.Project), cmp.Compare(a.Reference, b.Reference))
	})
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		row := rows.memoryFileConflicts[id]
		if !rows.validArchiveFileConflict(row) {
			return errors.New("MongoDB archive file conflict has invalid coordinates, key or revision links")
		}
		var base *int
		address := memoryKey(id.Project, row.ref().Address())
		if _, exists := rows.memoryRevisions[memoryRevisionID{Memory: address, Version: row.Candidate.Base}]; exists {
			base = &row.Candidate.Base
		}
		image.memoryFileConflicts = append(image.memoryFileConflicts, archivedMemoryFileConflict{memoryFileConflict: row, boundBase: base})
	}
	for _, id := range slices.SortedFunc(maps.Keys(rows.memoryFileReceipts), compareArchiveReceiptIDs) {
		if err := ctx.Err(); err != nil {
			return err
		}
		prior := rows.memoryFileReceipts[id]
		_, project := rows.projects[id.Scope]
		if !project || id.Principal != archiveOwner || !identifier.MatchString(id.Request) ||
			!archiveDigest(prior.Fingerprint) || prior.Count != 1 || prior.CredentialFingerprint != "" || !validFileReceipt(id, prior.Body, rows.memoryFileConflicts) {
			return errors.New("MongoDB archive file sync receipt has invalid coordinates or result")
		}
		image.memoryFileReceipts = append(image.memoryFileReceipts, storage.RuntimeArchiveReceipt{
			CommandKey: storage.CommandKey{Project: id.Scope.Project, Principal: id.Principal, Kind: id.Kind, RequestID: id.Request},
			Receipt:    storage.Receipt{Fingerprint: prior.Fingerprint, Body: prior.Body},
		})
	}
	return nil
}

func (rows *mongoArchiveRows) validArchiveFileConflict(row memoryFileConflict) bool {
	p, candidate := row.ID.Project, row.Candidate
	creator, known := rows.agents[agentID{Tenant: p.Tenant, Actor: candidate.CreatedBy}]
	if !row.validState(p) || !known || !creator.Owner || len(candidate.Incoming) > maxRuntimeMemoryBytes+128 {
		return false
	}
	key, err := storage.ContentEnvelopeKeyID(candidate.Incoming)
	if _, found := rows.planKeys[contentKeyID{Project: p, KeyID: key}]; err != nil || !found {
		return false
	}
	address := memoryKey(p, row.ref().Address())
	if _, found := rows.memoryRevisions[memoryRevisionID{Memory: address, Version: candidate.Observed}]; !found {
		return false
	}
	if row.ResolvedAt == nil {
		return true
	}
	resolver, known := rows.agents[agentID{Tenant: p.Tenant, Actor: row.ResolvedBy}]
	_, resolved := rows.memoryRevisions[memoryRevisionID{Memory: address, Version: row.ResolvedVersion}]
	return resolved && known && resolver.Owner
}

func validFileReceipt(id receiptID, body []byte, conflicts map[memoryFileConflictID]memoryFileConflict) bool {
	var result storage.MemoryFileSyncResult
	if json.Unmarshal(body, &result) != nil || !validMemoryFileResult(id.Kind, result) {
		return false
	}
	if result.ConflictID == "" {
		// Applied and unchanged receipts record a digest without a file address.
		return true
	}
	conflict, known := conflicts[memoryFileConflictID{Project: id.Scope, Reference: result.ConflictID}]
	if result.State == "conflict" {
		return known && conflict.Candidate.Observed == result.Head.Version
	}
	return known && conflict.ResolvedAt != nil && conflict.ResolvedVersion == result.Head.Version
}

func (archive RuntimeArchive) memoryFileTables(keys *storage.ContentKeyring) []storage.CutoverTable {
	var tables []storage.CutoverTable
	if len(archive.memoryFileConflicts) != 0 {
		var rows []func() ([]any, error)
		for _, conflict := range archive.memoryFileConflicts {
			rows = append(rows, func() ([]any, error) { return conflict.cutoverValues(keys) })
		}
		tables = append(tables, storage.CutoverTable{Name: "memory_file_conflicts", Relation: "memory_file_conflicts",
			Columns: strings.Fields("tenant_id project_id id machine logical_path base_version bound_base_version observed_version incoming_body incoming_digest created_by created_at resolution resolved_version resolved_by resolved_at"),
			Open: func(ctx context.Context) (storage.CutoverRows, error) {
				if err := verifyArchiveKnowledgeKeys(ctx, keys, archive.documentKeys); err != nil {
					return nil, err
				}
				if err := verifyArchiveKnowledgeKeys(ctx, keys, archive.memoryKeys); err != nil {
					return nil, err
				}
				return &archiveProjectionRows{ctx: ctx, rows: rows}, nil
			}})
	}
	if len(archive.memoryFilePins) != 0 {
		var rows []func() ([]any, error)
		for _, pin := range archive.memoryFilePins {
			rows = append(rows, func() ([]any, error) {
				id := pin.ID.Memory
				if pin.PinnedBy == "" && pin.PinnedAt.IsZero() {
					return []any{id.Project.Tenant, id.Project.Project, id.Key, pin.ID.Version, nil, nil}, nil
				}
				return []any{id.Project.Tenant, id.Project.Project, id.Key, pin.ID.Version, pin.PinnedBy, pin.PinnedAt.UTC()}, nil
			})
		}
		tables = append(tables, storage.CutoverTable{Name: "memory_file_pins", Relation: "memory_file_pins",
			Columns: strings.Fields("tenant_id project_id memory_key version pinned_by pinned_at"),
			Open: func(ctx context.Context) (storage.CutoverRows, error) {
				return &archiveProjectionRows{ctx: ctx, rows: rows}, nil
			},
		})
	}
	return tables
}

func (row archivedMemoryFileConflict) cutoverValues(keys *storage.ContentKeyring) ([]any, error) {
	body, err := openStoredMemoryFileCandidate(keys, row.memoryFileConflict)
	if err != nil {
		return nil, err
	}
	p, candidate := row.ID.Project, row.Candidate
	var base, resolved, resolvedBy, resolvedAt any
	if row.boundBase != nil {
		base = *row.boundBase
	}
	if row.ResolvedAt != nil {
		resolved, resolvedBy, resolvedAt = row.ResolvedVersion, row.ResolvedBy, row.ResolvedAt.UTC()
	}
	return []any{p.Tenant, p.Project, row.ID.Reference, candidate.Machine, candidate.Path, candidate.Base, base, candidate.Observed,
		body, candidate.Digest, candidate.CreatedBy, candidate.CreatedAt.UTC(), candidate.Resolution, resolved, resolvedBy, resolvedAt}, nil
}
