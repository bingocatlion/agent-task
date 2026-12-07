// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const (
	memoryFilePinCollection  = "memory_file_pins"
	maxFileRetentionAgeHours = 24 * 365 * 100
	maxFileRetentionBatch    = 1000
)

// PinRuntimeMemoryFile changes retention protection for callers without a request identifier.
func (s *Store) PinRuntimeMemoryFile(ctx context.Context, key storage.ProjectKey, token string, file storage.MemoryFileRef, pinned bool) error {
	_, err := s.PinRuntimeMemoryFileWithReceipt(ctx, key, token, storage.MemoryFilePin{MemoryFileRef: file, Pinned: &pinned})
	return err
}

// PinRuntimeMemoryFileWithReceipt checks the Owner in the transaction that changes protection.
func (s *Store) PinRuntimeMemoryFileWithReceipt(ctx context.Context, key storage.ProjectKey, token string, in storage.MemoryFilePin) (storage.MemoryFilePin, error) {
	if !validMemoryFile(key, in.MemoryFileRef) || in.Version <= 0 {
		return storage.MemoryFilePin{}, fault("VALIDATION", "Supply a supported file path and an exact version.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(key), in.RequestID, func(ctx context.Context, _ bool) (storage.MemoryFilePin, error) {
		actor, project, err := s.fenceOwnerProject(ctx, key, token)
		if err != nil {
			return storage.MemoryFilePin{}, err
		}
		id := memoryRevisionID{Memory: memoryKey(project.ID, in.Address()), Version: in.Version}
		return in.Record(ctx, credentialReceipts{s, key.Tenant}, func() error {
			if _, err := s.setWorkspaceFilePin(ctx, project, actor.ID, id, *in.Pinned); err != nil || in.RequestID == "" {
				return err
			}
			return s.appendLeaseEvent(ctx, &project, "", actor.ID, storage.MemoryFilePinEvent, in.Status())
		})
	})
}

// setWorkspaceFilePin checks visibility under the same project fence used for pruning.
func (s *Store) setWorkspaceFilePin(ctx context.Context, p projectState, actor string, id memoryRevisionID, pinned bool) (bool, error) {
	filter := bson.D{{Key: "_id", Value: id}}
	pins := s.db.Collection(memoryFilePinCollection)
	if !pinned {
		_, err := pins.DeleteOne(ctx, filter)
		return err == nil, err
	}
	head, err := s.readMemoryHead(ctx, id.Memory)
	if err != nil {
		return false, err
	}
	if id.Version <= head.Retired || id.Version > head.Version {
		return false, fault("NOT_FOUND", "Memory file version was not found.")
	}
	var row struct {
		ID memoryRevisionID `bson:"_id"`
	}
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err = s.db.Collection(memoryRevisionCollection).FindOne(ctx, filter, opts).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, fault("NOT_FOUND", "Memory file version was not found.")
	}
	if err != nil {
		return false, err
	}
	if row.ID != id {
		return false, errors.New("MongoDB file revision returned invalid pin coordinates")
	}
	fields := bson.D{{Key: "pinned_at", Value: p.LeaseClock}, {Key: "pinned_by", Value: actor}}
	_, err = pins.UpdateByID(ctx, id, bson.D{{Key: "$setOnInsert", Value: fields}}, options.UpdateOne().SetUpsert(true))
	return err == nil, err
}

// RetainRuntimeMemoryFiles plans or deletes a limited batch of unreferenced, old file revisions.
func (s *Store) RetainRuntimeMemoryFiles(ctx context.Context, key storage.ProjectKey, token string, in storage.MemoryFileRetentionInput) (storage.MemoryFileRetentionReport, error) {
	var zero storage.MemoryFileRetentionReport
	if !validMemoryFileRetention(key, in) {
		return zero, fault("VALIDATION", "Supply a positive retention policy and a batch limit from 1 through 1000.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	retain := func(ctx context.Context) (storage.MemoryFileRetentionReport, error) {
		actor, p, err := s.fenceOwnerProject(ctx, key, token)
		if err != nil {
			return zero, err
		}
		return in.Record(ctx, credentialReceipts{s, key.Tenant}, func() (storage.MemoryFileRetentionReport, error) {
			count, err := s.retainMemoryFileRevisions(ctx, p, in)
			if err == nil && in.Apply && count > 0 {
				err = s.appendLeaseEvent(ctx, &p, "", actor.ID, "knowledge_retention_applied", "")
			}
			return storage.MemoryFileRetentionReport{Project: key.Project, Applied: in.Apply, FileVersions: count}, err
		})
	}
	if !in.Apply {
		return runTransaction(ctx, s.db.Client(), "", retain)
	}
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(key), in.RequestID,
		func(ctx context.Context, _ bool) (storage.MemoryFileRetentionReport, error) {
			return retain(ctx)
		})
}

// validMemoryFileRetention enforces the portable batch and age limits.
func validMemoryFileRetention(key storage.ProjectKey, in storage.MemoryFileRetentionInput) bool {
	return validProjectKey(key) && in.Project == key.Project && in.FileKeepVersions > 0 &&
		in.FileMaxAgeHours > 0 && in.FileMaxAgeHours <= maxFileRetentionAgeHours && in.Limit > 0 && in.Limit <= maxFileRetentionBatch
}

type fileRetentionCandidate struct {
	ID      memoryRevisionID `bson:"_id"`
	Created time.Time        `bson:"created_at"`
	Newer   int              `bson:"newer"`
	Current int              `bson:"current"`
	Retired int              `bson:"retired"`
}

// retainMemoryFileRevisions shares candidate selection between preview and apply.
func (s *Store) retainMemoryFileRevisions(ctx context.Context, p projectState, in storage.MemoryFileRetentionInput) (int, error) {
	cutoff := p.LeaseClock.Add(-time.Duration(in.FileMaxAgeHours) * time.Hour)
	collection := s.db.Collection(memoryRevisionCollection)
	candidates, err := aggregateRuntimeRows[fileRetentionCandidate](ctx, collection, memoryFileRetentionPipeline(p.ID, in, cutoff))
	if err != nil {
		return 0, err
	}
	ids, err := checkedFileRetentionIDs(p.ID, candidates, in, cutoff)
	if err != nil || len(ids) == 0 || !in.Apply {
		return len(ids), err
	}
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}}
	result, err := collection.DeleteMany(ctx, filter)
	if err != nil {
		return 0, err
	}
	if result.DeletedCount != int64(len(ids)) {
		return 0, errors.New("MongoDB file revisions changed during retention")
	}
	return len(ids), nil
}

// checkedFileRetentionIDs verifies the scope and authoritative bounds before any deletion.
func checkedFileRetentionIDs(p projectID, candidates []fileRetentionCandidate, in storage.MemoryFileRetentionInput, cutoff time.Time) ([]memoryRevisionID, error) {
	if len(candidates) > in.Limit {
		return nil, errors.New("MongoDB file retention exceeded the requested limit")
	}
	key := storage.ProjectKey{Tenant: p.Tenant, Project: p.Project}
	ids := make([]memoryRevisionID, 0, len(candidates))
	seen := make(map[memoryRevisionID]bool, len(candidates))
	for _, candidate := range candidates {
		id := candidate.ID
		if id.Memory.Project != p || id.Memory.Scope != "file" || !validRuntimeMemoryRef(key, id.Memory.ref(id.Version)) ||
			id.Version <= 0 || id.Version >= candidate.Current || candidate.Retired < 0 || candidate.Retired > candidate.Current ||
			id.Version == candidate.Retired || candidate.Newer != in.FileKeepVersions ||
			candidate.Created.IsZero() || !candidate.Created.Before(cutoff) || seen[id] {
			return nil, errors.New("MongoDB file retention returned an invalid candidate")
		}
		seen[id] = true
		ids = append(ids, id)
	}
	return ids, nil
}
