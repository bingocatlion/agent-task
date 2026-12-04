// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

// DocumentVersionCount reports protected document coverage without reading plaintext.
func (archive RuntimeArchive) DocumentVersionCount() int { return len(archive.documents) }

func (rows *mongoArchiveRows) projectDocuments(ctx context.Context, archive *RuntimeArchive) error {
	documentProjects := make(map[projectID]bool)
	archive.documents = slices.SortedFunc(maps.Values(rows.documents), func(a, b documentRevision) int {
		return cmp.Or(cmp.Compare(a.ID.Project.Project, b.ID.Project.Project), cmp.Compare(a.ID.Change, b.ID.Change),
			cmp.Compare(a.ID.Task, b.ID.Task), cmp.Compare(a.ID.Name, b.ID.Name), cmp.Compare(a.ID.Version, b.ID.Version))
	})
	var last documentID
	var version int
	for _, row := range archive.documents {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !rows.validArchiveDocument(row) {
			return errors.New("MongoDB archive document has invalid scope, metadata or key registration")
		}
		base := row.ID
		base.Version = 0
		if base != last {
			last, version = base, 0
		}
		version++
		if row.ID.Version != version {
			return errors.New("MongoDB archive document versions are not consecutive")
		}
		documentProjects[row.ID.Project] = true
	}
	archive.documentKeys = make(map[contentKeyID]contentKeyDocument)
	for id, key := range rows.planKeys {
		if !documentProjects[id.Project] {
			archive.Unmapped[planContentKeyCollection]++
			continue
		}
		archive.documentKeys[id] = key
	}
	for _, key := range slices.SortedFunc(maps.Keys(rows.documentReceipts), compareArchiveReceiptIDs) {
		if err := ctx.Err(); err != nil {
			return err
		}
		prior := rows.documentReceipts[key]
		var meta storage.DocumentMeta
		if err := json.Unmarshal(prior.Body, &meta); err != nil || meta.Project != key.Scope.Project ||
			!identifier.MatchString(key.Request) || !archiveDigest(prior.Fingerprint) || prior.Count != 1 || prior.CredentialFingerprint != "" {
			return errors.New("MongoDB archive document receipt has invalid coordinates or metadata")
		}
		document, found := rows.documents[documentKey(key.Scope, meta.DocumentRef)]
		meta.Created = meta.Created.UTC()
		principal := meta.Author
		if principal == archiveOwner {
			principal = "@owner"
		}
		if !found || meta != document.Meta || key.Principal != principal {
			return errors.New("MongoDB archive document receipt does not match its original revision")
		}
		archive.documentReceipts = append(archive.documentReceipts, storage.RuntimeArchiveReceipt{
			CommandKey: storage.CommandKey{Project: key.Scope.Project, Principal: key.Principal, Kind: key.Kind, RequestID: key.Request},
			Receipt:    storage.Receipt{Fingerprint: prior.Fingerprint, Body: prior.Body},
		})
	}
	return nil
}

func (rows *mongoArchiveRows) validArchiveDocument(row documentRevision) bool {
	p, meta := row.ID.Project, row.Meta
	_, projectExists := rows.projects[p]
	_, authorExists := rows.agents[agentID{Tenant: p.Tenant, Actor: meta.Author}]
	if !projectExists || !authorExists || !validDocumentScope(storage.ProjectKey{Tenant: p.Tenant, Project: p.Project}, meta.DocumentScope) ||
		!validDocumentRevision(p, row) || len(meta.MediaType) > 128 || !storage.ValidTaskText(meta.MediaType) || strings.ContainsAny(meta.MediaType, "\r\n") {
		return false
	}
	if meta.TaskID != "" {
		task, found := rows.tasks[taskID{Scope: p, Task: meta.TaskID}]
		if !found || task.Value.Change != meta.Change {
			return false
		}
	} else if meta.Change != "" {
		if _, found := rows.plans[planID{Scope: p, Change: meta.Change}]; !found {
			return false
		}
	}
	key, err := storage.ContentEnvelopeKeyID(row.Content)
	ledger, found := rows.planKeys[contentKeyID{Project: p, KeyID: key}]
	return err == nil && found && len(ledger.Tag) == sha256.Size
}

func (archive RuntimeArchive) openDocuments(ctx context.Context, keys *storage.ContentKeyring) (storage.CutoverDocuments, error) {
	if err := verifyArchiveKnowledgeKeys(ctx, keys, archive.documentKeys); err != nil {
		return nil, err
	}
	return &archiveDocumentStream{ctx: ctx, rows: archive.documents, source: Store{contentKeys: keys}}, nil
}

func verifyArchiveKnowledgeKeys(ctx context.Context, keys *storage.ContentKeyring, registered map[contentKeyID]contentKeyDocument) error {
	return verifyArchiveContentKeys(ctx, keys, registered, planContentNamespace)
}

func verifyArchiveContentKeys(ctx context.Context, keys *storage.ContentKeyring, registered map[contentKeyID]contentKeyDocument,
	namespace func(projectID) string) error {
	if keys == nil {
		return errors.New("protected MongoDB content requires the original content keyring")
	}
	for id, row := range registered {
		if err := ctx.Err(); err != nil {
			return err
		}
		scope := namespace(id.Project) + "\x00" + id.Project.Project
		tag, err := keys.VerificationTag(id.KeyID, scope)
		if err != nil || !hmac.Equal(tag, row.Tag) {
			return errors.New("the source content keyring does not match the MongoDB project")
		}
	}
	return nil
}

type archiveDocumentStream struct {
	ctx    context.Context
	rows   []documentRevision
	source Store
	pos    int
}

func (r *archiveDocumentStream) Next() bool {
	if r.ctx.Err() != nil || r.pos == len(r.rows) {
		return false
	}
	r.pos++
	return true
}

func (r *archiveDocumentStream) Document() (storage.Document, error) {
	row := r.rows[r.pos-1]
	content, err := r.source.openPlanDocument(row)
	return storage.Document{DocumentMeta: row.Meta, Content: content}, err
}

func (r *archiveDocumentStream) Err() error   { return r.ctx.Err() }
func (r *archiveDocumentStream) Close() error { return nil }
