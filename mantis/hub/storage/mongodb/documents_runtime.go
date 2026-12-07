// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

func validDocumentScope(key storage.ProjectKey, scope storage.DocumentScope) bool {
	return validProjectKey(key) && scope.Project == key.Project &&
		(scope.Change == "" || identifier.MatchString(scope.Change)) &&
		(scope.TaskID == "" || identifier.MatchString(scope.TaskID))
}

func (s *Store) resolveDocumentScope(ctx context.Context, p projectID, scope storage.DocumentScope) (storage.DocumentScope, taskDocument, error) {
	if scope.TaskID != "" {
		task, err := s.readClaimTask(ctx, p, scope.TaskID)
		if err != nil {
			return scope, task, err
		}
		if scope.Change != "" && scope.Change != task.Value.Change {
			return scope, task, fault("VALIDATION", "The task belongs to a different change.")
		}
		scope.Change = task.Value.Change
		return scope, task, nil
	}
	if scope.Change != "" {
		id := planID{Scope: p, Change: scope.Change}
		err := s.db.Collection(planCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			err = fault("NOT_FOUND", "Change not found.")
		}
		return scope, taskDocument{}, err
	}
	return scope, taskDocument{}, nil
}

// PutRuntimeDocument commits the encrypted revision, its event, and any lease renewal together.
func (s *Store) PutRuntimeDocument(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeDocumentDraft) (storage.DocumentMeta, error) {
	var zero storage.DocumentMeta
	if !validDocumentScope(key, in.DocumentScope) || !identifier.MatchString(in.Name) ||
		len(in.Content) == 0 || len(in.Content) > storage.MaxPlanFileBytes || len(in.MediaType) > 128 ||
		strings.ContainsAny(in.MediaType, "\r\n") || !storage.ValidTaskText(in.MediaType) {
		return zero, fault("VALIDATION", "A valid document address and content up to 1 MiB are required.")
	}
	if in.RequestID != "" && !identifier.MatchString(in.RequestID) {
		return zero, fault("VALIDATION", "Supply a valid request ID.")
	}
	if in.MediaType == "" {
		in.MediaType = "application/octet-stream"
	}
	ctx = storage.WithDocumentCredentialOperation(ctx, in.DocumentRef, storage.CredentialDocumentWrite)
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(key), in.RequestID, func(ctx context.Context, _ bool) (storage.DocumentMeta, error) {
		actor, project, err := s.fenceContentWriter(ctx, key, token)
		if err != nil {
			return zero, err
		}
		scope, task, err := s.resolveDocumentScope(ctx, project.ID, in.DocumentScope)
		if err != nil {
			return zero, err
		}
		renew := !actor.Owner && scope.TaskID != ""
		if renew && !activeLease(task, actor.ID, in.ClaimToken, 0, project.LeaseClock) {
			return zero, leaseLost()
		}
		receipts := credentialReceipts{store: s, tenant: key.Tenant}
		return in.RecordRevision(ctx, receipts, actor.ID, actor.Owner, func() (storage.DocumentMeta, error) {
			if err := s.usePlanContentKey(ctx, project.ID); err != nil {
				return zero, err
			}
			ref := storage.DocumentRef{DocumentScope: scope, Name: in.Name}
			meta, err := s.appendDocumentRevision(ctx, project, actor.ID, ref, in.MediaType, in.Content, false)
			if err != nil {
				return zero, err
			}
			if renew {
				if err := s.renewTask(ctx, &project, &task, actor.ID, storage.TaskHeartbeat{}); err != nil {
					return zero, err
				}
			}
			return meta, s.appendLeaseEvent(ctx, &project, scope.TaskID, actor.ID, "document_saved", "")
		})
	})
}

// fenceContentWriter checks the current write grant before fencing a content mutation.
func (s *Store) fenceContentWriter(ctx context.Context, key storage.ProjectKey, token string) (storage.RuntimeActor, projectState, error) {
	actor, err := s.fenceActor(ctx, key.Tenant, key.Project, token)
	if err != nil {
		return actor, projectState{}, err
	}
	if !actor.Owner && (actor.Reviewer || (actor.Scope != "write" && actor.Scope != "admin")) {
		return actor, projectState{}, fault("FORBIDDEN", "Write permission is required.")
	}
	project, err := s.fenceLeaseProject(ctx, key)
	if err == nil && !actor.Owner {
		_, err = s.workerCredentialDeadline(ctx, project, token)
	}
	return actor, project, err
}

// ReadRuntimePlanDocument uses the exact document scope for credential checks and decryption.
func (s *Store) ReadRuntimePlanDocument(ctx context.Context, key storage.ProjectKey, token string, ref storage.DocumentRef) (storage.Document, error) {
	var zero storage.Document
	if !validDocumentScope(key, ref.DocumentScope) || !identifier.MatchString(ref.Name) || ref.Version < 0 {
		return zero, fault("VALIDATION", "Supply a valid document address.")
	}
	ctx = storage.WithDocumentCredentialOperation(ctx, ref, storage.CredentialDocumentRead)
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.Document, error) {
		_, p, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return zero, err
		}
		resolved := ref
		resolved.DocumentScope, _, err = s.resolveDocumentScope(ctx, p.ID, ref.DocumentScope)
		if err != nil {
			return zero, err
		}
		row, err := s.loadPlanDocument(ctx, p.ID, resolved)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return zero, fault("NOT_FOUND", "Document not found.")
		}
		if err != nil {
			return zero, err
		}
		if s.contentKeys == nil {
			return zero, fault("VALIDATION", "MongoDB document storage requires an explicit shared content keyring.")
		}
		keyID, err := storage.ContentEnvelopeKeyID(row.Content)
		if err != nil {
			return zero, err
		}
		if err := s.verifyProjectContentKey(ctx, planContentKeyCollection, planContentNamespace(p.ID), p.ID, keyID, false); err != nil {
			return zero, err
		}
		content, err := s.openPlanDocument(row)
		return storage.Document{DocumentMeta: row.Meta, Content: content}, err
	})
}

// ListRuntimePlanDocuments exposes the latest metadata per document within one project scope.
func (s *Store) ListRuntimePlanDocuments(ctx context.Context, key storage.ProjectKey, token string, scope storage.DocumentScope) ([]storage.DocumentMeta, error) {
	if !validDocumentScope(key, scope) {
		return nil, fault("VALIDATION", "Supply a valid document scope.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.DocumentMeta, error) {
		_, p, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return nil, err
		}
		scope, _, err := s.resolveDocumentScope(ctx, p.ID, scope)
		if err != nil {
			return nil, err
		}
		return s.listDocumentMetadata(ctx, p.ID, scope)
	})
}

func (s *Store) listDocumentMetadata(ctx context.Context, p projectID, scope storage.DocumentScope) ([]storage.DocumentMeta, error) {
	pipeline := mongo.Pipeline{
		{{Key: "$match", Value: documentScopeFilter(p, scope)}},
		{{Key: "$sort", Value: bson.D{{Key: "_id.name", Value: -1}, {Key: "_id.version", Value: -1}}}},
		{{Key: "$project", Value: bson.D{{Key: "meta", Value: 1}, {Key: knowledgeCreatedSubmillisField, Value: 1}}}},
		{{Key: "$group", Value: bson.D{{Key: "_id", Value: "$_id.name"},
			{Key: "row", Value: bson.D{{Key: "$first", Value: "$$ROOT"}}}}}},
		{{Key: "$replaceRoot", Value: bson.D{{Key: "newRoot", Value: "$row"}}}},
		{{Key: "$sort", Value: bson.D{{Key: "_id.name", Value: 1}}}},
	}
	rows, err := aggregateRuntimeRows[documentRevision](ctx, s.db.Collection(planDocumentCollection), pipeline)
	if err != nil {
		return nil, err
	}
	out := make([]storage.DocumentMeta, 0, len(rows))
	for _, row := range rows {
		if !validDocumentRevision(p, row) || row.Meta.DocumentScope != scope {
			return nil, errors.New("MongoDB document revision has invalid coordinates")
		}
		out = append(out, row.Meta)
	}
	return out, nil
}
