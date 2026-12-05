// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const memoryFileConflictPageSize = 100

// validFileResolution covers the three supported Owner decisions.
func validFileResolution(value string) bool {
	return value == "current" || value == "incoming" || value == "merged"
}

// ResolveRuntimeMemoryFileConflict applies a reviewed candidate or preserves the inspected current state.
func (s *Store) ResolveRuntimeMemoryFileConflict(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeMemoryFileResolution) (storage.MemoryFileSyncResult, error) {
	var zero storage.MemoryFileSyncResult
	if !validProjectKey(key) || !identifier.MatchString(in.ConflictID) || in.ExpectedVersion <= 0 ||
		!identifier.MatchString(in.RequestID) || !storage.ValidSHA256(in.Fingerprint) ||
		!validFileResolution(in.Resolution) || !utf8.ValidString(in.Body) || len(in.Body) > maxRuntimeMemoryBytes {
		return zero, fault("VALIDATION", "Supply a conflict ID, expected version and request ID for the decision.")
	}
	out, err := s.memoryFileCommand(ctx, key, token, memoryFileResolveKind, in.RequestID, in.Fingerprint,
		func(ctx context.Context, p *projectState, actor string) (storage.MemoryFileSyncResult, error) {
			return s.resolveMemoryFile(ctx, p, actor, in)
		})
	if err == nil && out.ConflictID != in.ConflictID {
		return zero, errors.New("MongoDB memory file receipt describes a different conflict")
	}
	return out, err
}

// resolveMemoryFile checks the current version and removal state before accepting the Owner's decision.
func (s *Store) resolveMemoryFile(ctx context.Context, p *projectState, actor string, in storage.RuntimeMemoryFileResolution) (storage.MemoryFileSyncResult, error) {
	var zero storage.MemoryFileSyncResult
	row, err := s.loadMemoryFileConflict(ctx, p.ID, in.ConflictID)
	if err != nil {
		return zero, err
	}
	if row.Candidate.Resolution != "" {
		return zero, fault("CONFLICT", "This memory file conflict has already been resolved.")
	}
	incoming, err := s.openMemoryFileCandidate(ctx, row)
	if err != nil {
		return zero, err
	}
	head, current, err := s.openWorkspaceFile(ctx, p.ID, row.ref())
	if err != nil {
		return zero, err
	}
	view := storage.FileMemoryHead(head.Version, head.Retired, current.Body)
	if head.Version < row.Candidate.Observed || head.Version != in.ExpectedVersion || view.Deleted != in.ExpectedDeleted {
		return zero, fault("CONFLICT", "The memory file changed. Review the current version before deciding.")
	}
	if in.Resolution != "current" {
		body := incoming
		if in.Resolution == "merged" {
			body = in.Body
		}
		if view.Deleted || body != current.Body {
			saved, err := s.appendWorkspaceFile(ctx, p, head, actor, body)
			if err != nil {
				return zero, err
			}
			view = storage.FileMemoryHead(saved.Version, head.Retired, saved.Body)
		}
	}
	filter := bson.D{{Key: "_id", Value: row.ID}, {Key: "resolution", Value: ""}}
	fields := bson.D{{Key: "resolution", Value: in.Resolution}, {Key: "resolved_version", Value: view.Version},
		{Key: "resolved_at", Value: p.LeaseClock}, {Key: "resolved_by", Value: actor}}
	if remainder := timelineRemainder(p.LeaseClock); remainder != 0 {
		fields = append(fields, bson.E{Key: "resolved_submillis", Value: remainder})
	}
	updated, err := s.db.Collection(memoryFileConflictCollection).UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: fields}})
	if err != nil {
		return zero, err
	}
	if updated.MatchedCount != 1 {
		return zero, fault("CONFLICT", "This memory file conflict has already been resolved.")
	}
	err = s.appendLeaseEvent(ctx, p, "", actor, "memory_file_conflict_resolved", in.ConflictID)
	return storage.MemoryFileSyncResult{State: "resolved", Head: view, ConflictID: in.ConflictID}, err
}

// ReadRuntimeMemoryFileConflict returns the candidate and still-visible comparison revisions to the Owner.
func (s *Store) ReadRuntimeMemoryFileConflict(ctx context.Context, key storage.ProjectKey, token, id string) (storage.RuntimeMemoryFileConflict, error) {
	var zero storage.RuntimeMemoryFileConflict
	if !validProjectKey(key) || !identifier.MatchString(id) {
		return zero, fault("VALIDATION", "A valid project and conflict ID are required.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuntimeMemoryFileConflict, error) {
		p, err := s.readMemoryFileProject(ctx, key, token)
		if err != nil {
			return zero, err
		}
		row, err := s.loadMemoryFileConflict(ctx, p.ID, id)
		if err != nil {
			return zero, err
		}
		return s.expandMemoryFileConflict(ctx, row)
	})
}

// conflictSummary exposes list metadata without ciphertext or approval details.
func (c memoryFileConflict) conflictSummary() storage.RuntimeMemoryFileConflict {
	return storage.RuntimeMemoryFileConflict{MemoryFileRef: c.ref(), ID: c.ID.Reference,
		BaseVersion: c.Candidate.Base, ObservedVersion: c.Candidate.Observed, CreatedAt: c.Candidate.CreatedAt.UTC()}
}

// expandMemoryFileConflict decrypts the candidate and returns each available comparison revision once.
func (s *Store) expandMemoryFileConflict(ctx context.Context, row memoryFileConflict) (storage.RuntimeMemoryFileConflict, error) {
	out := row.conflictSummary()
	data := row.Candidate
	incoming, err := s.openMemoryFileCandidate(ctx, row)
	if err != nil {
		return out, err
	}
	out.Incoming, out.IncomingDigest, out.CreatedBy = incoming, data.Digest, data.CreatedBy
	out.Resolution, out.ResolvedVersion, out.ResolvedBy = data.Resolution, row.ResolvedVersion, row.ResolvedBy
	if row.ResolvedAt != nil {
		at := row.ResolvedAt.UTC()
		out.ResolvedAt = &at
	}
	head, current, err := s.openWorkspaceFile(ctx, row.ID.Project, out.MemoryFileRef)
	if err != nil {
		return out, err
	}
	if head.Version < data.Observed {
		return out, errors.New("MongoDB workspace head predates the conflict observation")
	}
	out.Head = storage.FileMemoryHead(head.Version, head.Retired, current.Body)
	if current.Version > 0 {
		out.Current = &current
	}
	out.Base, err = s.memoryFileComparison(ctx, head, data.Base, out.Current)
	if err != nil {
		return out, err
	}
	out.Observed, err = s.memoryFileComparison(ctx, head, data.Observed, out.Current, out.Base)
	return out, err
}

// memoryFileComparison hides deleted or pruned versions and reuses a previously checked revision.
func (s *Store) memoryFileComparison(ctx context.Context, head memoryHead, version int,
	prior ...*storage.RuntimeMemoryRecord) (*storage.RuntimeMemoryRecord, error) {
	if version <= head.Retired || version > head.Version {
		return nil, nil
	}
	for _, record := range prior {
		if record != nil && record.Version == version {
			return record, nil
		}
	}
	row, err := s.readMemoryVersion(ctx, head, version)
	var domain *storage.TaskClaimError
	if errors.As(err, &domain) && domain.Code == "NOT_FOUND" {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// ListRuntimeMemoryFileConflicts returns a bounded pending inbox without retrieving candidate ciphertext.
func (s *Store) ListRuntimeMemoryFileConflicts(ctx context.Context, key storage.ProjectKey, token, machine, after string) (storage.RuntimeMemoryFileConflicts, error) {
	var zero storage.RuntimeMemoryFileConflicts
	if !validProjectKey(key) || (machine != "" && !identifier.MatchString(machine)) || (after != "" && !identifier.MatchString(after)) {
		return zero, fault("VALIDATION", "Invalid project, machine or cursor for memory file conflicts.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuntimeMemoryFileConflicts, error) {
		p, err := s.readMemoryFileProject(ctx, key, token)
		if err != nil {
			return zero, err
		}
		return s.pendingMemoryFileConflicts(ctx, p.ID, machine, after)
	})
}

// pendingMemoryFileConflicts queries one page of the scoped pending inbox in ID order.
func (s *Store) pendingMemoryFileConflicts(ctx context.Context, p projectID, machine, after string) (storage.RuntimeMemoryFileConflicts, error) {
	var zero storage.RuntimeMemoryFileConflicts
	filter := append(projectTaskFilter(p), bson.E{Key: "resolution", Value: ""},
		bson.E{Key: "_id.id", Value: bson.D{{Key: "$gt", Value: after}}})
	if machine != "" {
		filter = append(filter, bson.E{Key: "machine", Value: machine})
	}
	opts := options.Find().SetLimit(memoryFileConflictPageSize + 1).SetSort(bson.D{{Key: "_id.id", Value: 1}}).
		SetProjection(bson.D{{Key: "incoming", Value: 0}})
	rows, err := findRuntimeRows[memoryFileConflict](ctx, s.db.Collection(memoryFileConflictCollection), filter, opts)
	if err != nil {
		return zero, err
	}
	out := storage.RuntimeMemoryFileConflicts{Items: make([]storage.RuntimeMemoryFileConflict, 0, min(len(rows), memoryFileConflictPageSize))}
	for _, row := range rows {
		if !row.validState(p) || row.Candidate.Resolution != "" || (machine != "" && row.Candidate.Machine != machine) ||
			row.ID.Reference <= after {
			return zero, errors.New("MongoDB memory file inbox contains an out-of-scope conflict")
		}
		if len(out.Items) == memoryFileConflictPageSize {
			out.NextAfterID = after
			break
		}
		out.Items = append(out.Items, row.conflictSummary())
		after = row.ID.Reference
	}
	return out, nil
}
