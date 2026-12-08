// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

type mongoRetentionBatch struct {
	RequestID    string
	FileVersions int
	Objects      []graphblob.RetentionTarget
}

type mongoRetentionStart struct {
	batch  *mongoRetentionBatch
	result storage.RuntimeKnowledgeRetentionResult
}

// applyRuntimeKnowledgeRetention keeps the project graph lock through the two transactions.
func (s *Store) applyRuntimeKnowledgeRetention(ctx context.Context, key storage.ProjectKey, token string,
	in storage.RuntimeKnowledgeRetention, fingerprint string,
) (storage.RuntimeKnowledgeRetentionResult, error) {
	project := keyForProject(key)
	start, err := runCredentialMutationWithContendedReceipt(ctx, s, project, in.RequestID, "", func(ctx context.Context) (mongoRetentionStart, error) {
		return s.prepareRuntimeRetention(ctx, key, token, in, fingerprint)
	})
	if err != nil || start.batch == nil {
		return start.result, err
	}
	result, err := runSingleTenantMutation(ctx, s, project, in.RequestID, func(ctx context.Context) (storage.RuntimeKnowledgeRetentionResult, error) {
		return s.finishRuntimeRetention(ctx, key, token, fingerprint, *start.batch)
	})
	return recoverTenantMutationReceipt(ctx, s, in.RequestID, result, err, func(ctx context.Context) (storage.RuntimeKnowledgeRetentionResult, error) {
		prior, err := s.readAuthorizedGraphRetention(ctx, key, token, in, fingerprint)
		if err != nil {
			return storage.RuntimeKnowledgeRetentionResult{}, err
		}
		if prior.receipt == nil {
			return storage.RuntimeKnowledgeRetentionResult{}, errMutationReceiptUnconfirmed
		}
		return *prior.receipt, nil
	})
}

// prepareRuntimeRetention reserves the original candidates before removing external objects.
func (s *Store) prepareRuntimeRetention(ctx context.Context, key storage.ProjectKey, token string,
	in storage.RuntimeKnowledgeRetention, fingerprint string,
) (mongoRetentionStart, error) {
	var start mongoRetentionStart
	actor, project, err := s.fenceOwnerProject(ctx, key, token)
	if err != nil {
		return start, err
	}
	p := project.ID
	command := projectCommandReceiptID(p, storage.KnowledgeRetentionReceiptKey(p.Project, in.RequestID))
	if command.Request != "" {
		result, found, err := readTaskResultReceipt[storage.RuntimeKnowledgeRetentionResult](ctx, s, command, fingerprint)
		if err != nil || found {
			start.result = result
			return start, err
		}
	}
	pendingKey := projectCommandReceiptID(p, storage.PendingKnowledgeRetentionKey(p.Project))
	saved, found, err := s.findTaskResultReceipt(ctx, pendingKey)
	if err != nil {
		return start, err
	}
	if found {
		var batch mongoRetentionBatch
		if err := json.Unmarshal(saved.Body, &batch); err != nil {
			return start, err
		}
		if saved.Fingerprint != fingerprint || batch.RequestID != in.RequestID {
			return start, fault("CONFLICT", "A knowledge retention batch is in progress. Retry the original request.")
		}
		start.batch = &batch
		return start, nil
	}
	if readingMongoReceipt(ctx) {
		return start, errMutationReceiptUnconfirmed
	}
	cutoff := project.LeaseClock.Add(-time.Duration(in.BlobMinAgeHours) * time.Hour)
	candidates, err := s.expiredGraphObjects(ctx, p, cutoff, in.Limit)
	if err != nil {
		return start, err
	}
	targets, err := s.reserveRuntimeRetentionTargets(candidates)
	if err != nil {
		return start, err
	}
	count, err := s.retainMemoryFileRevisions(ctx, project, in.MemoryFileRetentionInput)
	if err != nil {
		return start, err
	}
	if len(targets) == 0 {
		start.result.FileVersions = count
		return start, s.saveRuntimeRetentionResult(ctx, project, actor.ID, command, fingerprint, start.result)
	}
	batch := &mongoRetentionBatch{RequestID: in.RequestID, FileVersions: count, Objects: targets}
	if err := saveTaskResultReceipt(ctx, s, pendingKey, fingerprint, batch); err != nil {
		return start, err
	}
	start.batch = batch
	return start, s.appendLeaseEvent(ctx, &project, "", actor.ID, "knowledge_retention_prepared", "")
}

// reserveRuntimeRetentionTargets checks that the graph store can reconcile physical versions.
func (s *Store) reserveRuntimeRetentionTargets(candidates []graphRetentionCandidate) ([]graphblob.RetentionTarget, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	if _, ok := s.graphBlobs.(graphblob.JournalStore); !ok {
		return nil, errors.New("graph blob store does not support resumable retention")
	}
	targets := make([]graphblob.RetentionTarget, 0, len(candidates))
	for _, candidate := range candidates {
		target, err := graphblob.ReserveRetentionTarget(candidate.repository, candidate.object)
		if err != nil {
			return nil, err
		}
		targets = append(targets, target)
	}
	return targets, nil
}

// finishRuntimeRetention reconciles the reserved graph targets and atomically publishes completion.
func (s *Store) finishRuntimeRetention(ctx context.Context, key storage.ProjectKey, token, fingerprint string,
	batch mongoRetentionBatch,
) (storage.RuntimeKnowledgeRetentionResult, error) {
	var result storage.RuntimeKnowledgeRetentionResult
	actor, project, err := s.fenceOwnerProject(ctx, key, token)
	if err != nil {
		return result, err
	}
	blobs, ok := s.graphBlobs.(graphblob.JournalStore)
	if !ok {
		return result, errors.New("graph blob store does not support resumable retention")
	}
	p := project.ID
	repoID := func(repository string) repositoryID { return repositoryID{Scope: p, Repo: repository} }
	removed, err := graphblob.ReconcileRetention(ctx, blobs, batch.Objects,
		func(repository string) string { return graphBlobDirectory(repoID(repository)) },
		func(ctx context.Context, repository, digest string) (bool, error) {
			return s.graphObjectReferenced(ctx, repoID(repository), digest)
		})
	if err != nil {
		return result, err
	}
	pending := projectCommandReceiptID(p, storage.PendingKnowledgeRetentionKey(p.Project))
	cleared, err := s.db.Collection(receiptCollection).DeleteOne(ctx,
		bson.D{{Key: "_id", Value: pending}, {Key: "fingerprint", Value: fingerprint}})
	if err != nil {
		return result, err
	}
	if cleared.DeletedCount != 1 {
		return result, errors.New("pending knowledge retention batch disappeared")
	}
	result = storage.RuntimeKnowledgeRetentionResult{FileVersions: batch.FileVersions, GraphObjects: removed}
	command := projectCommandReceiptID(p, storage.KnowledgeRetentionReceiptKey(p.Project, batch.RequestID))
	return result, s.saveRuntimeRetentionResult(ctx, project, actor.ID, command, fingerprint, result)
}

// saveRuntimeRetentionResult commits the applicable event and receipt in the caller's transaction.
func (s *Store) saveRuntimeRetentionResult(ctx context.Context, project projectState, actor string, command receiptID,
	fingerprint string, result storage.RuntimeKnowledgeRetentionResult,
) error {
	if command.Request != "" {
		if err := saveTaskResultReceipt(ctx, s, command, fingerprint, result); err != nil {
			return err
		}
	}
	if result.FileVersions != 0 || result.GraphObjects != 0 {
		return s.appendLeaseEvent(ctx, &project, "", actor, "knowledge_retention_applied", "")
	}
	return nil
}

// rejectPendingRetentionSnapshot prevents an archive from dropping the unreferenced objects needed by a pending batch.
func rejectPendingRetentionSnapshot(raw bson.Raw) error {
	if kind, ok := raw.Lookup("_id", "kind").StringValueOK(); ok && kind == storage.PendingKnowledgeRetentionKind {
		return errors.New("finish pending knowledge retention batches before backing up or restoring MongoDB")
	}
	return nil
}
