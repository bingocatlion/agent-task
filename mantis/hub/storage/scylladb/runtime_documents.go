// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"math"
	"slices"
	"strconv"
	"strings"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeDocuments = (*TenantStore)(nil)

type runtimeDocumentRevision struct {
	Meta     storage.DocumentMeta
	Envelope []byte
}

func documentScopeKey(scope storage.DocumentScope) string {
	return scope.Project + "/" + scope.Change + "/" + scope.TaskID
}

func documentHeadKey(scope storage.DocumentScope) string {
	return "document-heads/" + documentScopeKey(scope)
}

func documentRevisionKey(ref storage.DocumentRef) string {
	return "document/" + documentScopeKey(ref.DocumentScope) + "/" + ref.Name + "/" + strconv.Itoa(ref.Version)
}

func validDocumentScope(key storage.ProjectKey, scope storage.DocumentScope) bool {
	return validProject(key) && scope.Project == key.Project && (scope.Change == "" || storage.ValidRuntimeIdentifier(scope.Change)) &&
		(scope.TaskID == "" || storage.ValidRuntimeIdentifier(scope.TaskID))
}

func resolveDocumentScope(ctx context.Context, view Snapshot, scope storage.DocumentScope) (storage.DocumentScope, storage.RuntimeTask, error) {
	var task storage.RuntimeTask
	if scope.TaskID != "" {
		var err error
		task, err = loadTaskRecord(ctx, view, scope.Project, scope.TaskID)
		if err != nil {
			return scope, task, err
		}
		if scope.Change != "" && scope.Change != task.Change {
			return scope, task, runtimeFault("VALIDATION", "The task belongs to a different change.")
		}
		scope.Change = task.Change
	} else if scope.Change != "" {
		_, found, err := record[runtimePlan](ctx, view, runtimePlanKey(scope.Project, scope.Change))
		if err != nil {
			return scope, task, err
		}
		if !found {
			return scope, task, runtimeFault("NOT_FOUND", "Change not found.")
		}
	}
	return scope, task, nil
}

func readDocumentHeads(ctx context.Context, view Snapshot, scope storage.DocumentScope) ([]storage.DocumentMeta, error) {
	heads, _, err := record[[]storage.DocumentMeta](ctx, view, documentHeadKey(scope))
	if err != nil {
		return nil, err
	}
	for i, meta := range heads {
		if meta.DocumentScope != scope || meta.Version < 1 || !storage.ValidRuntimeIdentifier(meta.Name) ||
			(i > 0 && heads[i-1].Name >= meta.Name) {
			return nil, ErrNodeIntegrity
		}
	}
	return heads, nil
}

func findDocumentHead(heads []storage.DocumentMeta, name string) (int, bool) {
	return slices.BinarySearchFunc(heads, name, func(meta storage.DocumentMeta, name string) int { return cmp.Compare(meta.Name, name) })
}

func (s *TenantStore) PutRuntimeDocument(ctx context.Context, key storage.ProjectKey, bearer string, in storage.RuntimeDocumentDraft) (storage.DocumentMeta, error) {
	var empty storage.DocumentMeta
	if !validDocumentScope(key, in.DocumentScope) || !storage.ValidRuntimeIdentifier(in.Name) || in.Version != 0 ||
		len(in.Content) == 0 || len(in.Content) > 1<<20 || len(in.MediaType) > 128 || strings.ContainsAny(in.MediaType, "\r\n") ||
		(in.RequestID != "" && !storage.ValidRuntimeIdentifier(in.RequestID)) {
		return empty, runtimeFault("VALIDATION", "Supply a valid document address and content up to 1 MiB.")
	}
	ctx = storage.WithDocumentCredentialOperation(ctx, in.DocumentRef, storage.CredentialDocumentWrite)
	return runRuntimeReceiptCommand(ctx, s, key.Tenant, in.RequestID, func(tx *runtimeMutation, receipts storage.ReceiptWriter) (storage.DocumentMeta, error) {
		held, err := tx.authorizeKnowledgeWrite(ctx, key, bearer)
		if err != nil {
			return empty, err
		}
		if err := s.requireKnowledgeKeys(); err != nil {
			return empty, err
		}
		scope, task, err := resolveDocumentScope(ctx, tx.snapshot, in.DocumentScope)
		if err != nil {
			return empty, err
		}
		if err := tx.requireKnowledgeTask(ctx, &held, task, in.ClaimToken, 0); err != nil {
			return empty, err
		}
		return in.RecordRevision(ctx, receipts, held.actor.ID, held.actor.Owner, func() (storage.DocumentMeta, error) {
			return s.appendDocumentRevision(ctx, tx, &held, scope, in)
		})
	})
}

func (s *TenantStore) appendDocumentRevision(ctx context.Context, tx *runtimeMutation, held *heldTask, scope storage.DocumentScope,
	in storage.RuntimeDocumentDraft) (storage.DocumentMeta, error) {
	var empty storage.DocumentMeta
	heads, err := readDocumentHeads(ctx, tx.snapshot, scope)
	if err != nil {
		return empty, err
	}
	position, found := findDocumentHead(heads, in.Name)
	ref := storage.DocumentRef{DocumentScope: scope, Name: in.Name, Version: 1}
	if found {
		if heads[position].Version == math.MaxInt {
			return empty, ErrNodeIntegrity
		}
		ref.Version += heads[position].Version
	}
	rowKey := documentRevisionKey(ref)
	envelope, err := s.contentKeys.Seal(tx.snapshot.tenant, scope.Project, []byte(rowKey), in.Content)
	if err != nil {
		return empty, err
	}
	meta := storage.DocumentMeta{DocumentRef: ref, MediaType: in.MediaType, Author: held.actor.ID, Created: held.at, Size: len(in.Content)}
	if found {
		heads[position] = meta
	} else {
		heads = slices.Insert(heads, position, meta)
	}
	if err := tx.put(documentHeadKey(scope), heads); err != nil {
		return empty, err
	}
	if err := tx.put(rowKey, runtimeDocumentRevision{Meta: meta, Envelope: envelope}); err != nil {
		return empty, err
	}
	if err := tx.renewKnowledgeTask(ctx, held); err != nil {
		return empty, err
	}
	return meta, tx.publishKnowledgeEvent(held, "document_saved")
}

func (s *TenantStore) ListRuntimePlanDocuments(ctx context.Context, key storage.ProjectKey, bearer string, scope storage.DocumentScope) (_ []storage.DocumentMeta, resultErr error) {
	if !validDocumentScope(key, scope) {
		return nil, runtimeFault("VALIDATION", "Supply a valid document scope.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	view, _, err := s.projectRead(ctx, key, bearer)
	if err != nil {
		return nil, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	scope, _, err = resolveDocumentScope(ctx, view, scope)
	if err != nil {
		return nil, err
	}
	heads, err := readDocumentHeads(ctx, view, scope)
	if heads == nil && err == nil {
		heads = []storage.DocumentMeta{}
	}
	return heads, err
}

func (s *TenantStore) ReadRuntimePlanDocument(ctx context.Context, key storage.ProjectKey, bearer string, ref storage.DocumentRef) (_ storage.Document, resultErr error) {
	var empty storage.Document
	if !validDocumentScope(key, ref.DocumentScope) || !storage.ValidRuntimeIdentifier(ref.Name) || ref.Version < 0 {
		return empty, runtimeFault("VALIDATION", "Supply a valid document address.")
	}
	ctx = storage.WithDocumentCredentialOperation(ctx, ref, storage.CredentialDocumentRead)
	view, _, err := s.projectRead(ctx, key, bearer)
	if err != nil {
		return empty, err
	}
	defer view.finishSnapshotRead(ctx, &resultErr)
	if err := s.requireKnowledgeKeys(); err != nil {
		return empty, err
	}
	ref.DocumentScope, _, err = resolveDocumentScope(ctx, view, ref.DocumentScope)
	if err != nil {
		return empty, err
	}
	if ref.Version == 0 {
		heads, err := readDocumentHeads(ctx, view, ref.DocumentScope)
		if err != nil {
			return empty, err
		}
		position, found := findDocumentHead(heads, ref.Name)
		if !found {
			return empty, runtimeFault("NOT_FOUND", "Document not found.")
		}
		ref.Version = heads[position].Version
	}
	rowKey := documentRevisionKey(ref)
	row, found, err := record[runtimeDocumentRevision](ctx, view, rowKey)
	if err != nil {
		return empty, err
	}
	if !found {
		return empty, runtimeFault("NOT_FOUND", "Document not found.")
	}
	if row.Meta.DocumentRef != ref || row.Meta.Size < 0 || row.Meta.Size > 1<<20 {
		return empty, ErrNodeIntegrity
	}
	body, err := s.contentKeys.Open(key.Tenant, key.Project, []byte(rowKey), row.Envelope)
	if err != nil {
		return empty, err
	}
	if len(body) != row.Meta.Size {
		return empty, ErrNodeIntegrity
	}
	return storage.Document{DocumentMeta: row.Meta, Content: body}, nil
}
