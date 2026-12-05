// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func (k archivedKnowledge) addDocumentRecord(family, coordinate string, body []byte) error {
	parts := strings.Split(coordinate, "/")
	if len(parts) < 3 {
		return ErrNodeIntegrity
	}
	scope := storage.DocumentScope{Project: parts[0], Change: parts[1], TaskID: parts[2]}
	if !k.validDocument(scope) {
		return ErrNodeIntegrity
	}
	if family == "document-heads" {
		heads, err := decodeArchiveValue[[]storage.DocumentMeta](body)
		if err != nil || len(parts) != 3 || len(heads) == 0 {
			return ErrNodeIntegrity
		}
		for i, head := range heads {
			if head.DocumentScope != scope || !k.validDocumentMeta(head) || (i > 0 && heads[i-1].Name >= head.Name) {
				return ErrNodeIntegrity
			}
		}
		k.documentHeads[scope] = heads
		return nil
	}
	row, err := decodeArchiveValue[runtimeDocumentRevision](body)
	if err != nil || len(parts) != 5 || row.Meta.DocumentScope != scope ||
		!k.validDocumentMeta(row.Meta) || documentRevisionKey(row.Meta.DocumentRef) != family+"/"+coordinate {
		return ErrNodeIntegrity
	}
	k.documents[row.Meta.DocumentRef] = row
	return nil
}

func (k archivedKnowledge) validDocument(scope storage.DocumentScope) bool {
	p := k.projects[scope.Project]
	if p == nil || !validDocumentScope(storage.ProjectKey{Tenant: k.tenant, Project: scope.Project}, scope) {
		return false
	}
	if scope.TaskID != "" {
		task, found := p.tasks[scope.TaskID]
		return found && task.Change == scope.Change
	}
	if scope.Change != "" {
		_, found := p.plans[scope.Change]
		return found
	}
	return true
}

func (k archivedKnowledge) validDocumentMeta(meta storage.DocumentMeta) bool {
	return storage.ValidRuntimeIdentifier(meta.Name) && meta.Version > 0 && k.validActor(meta.Author) && !meta.Created.IsZero() &&
		meta.Size >= 0 && meta.Size <= 1<<20 && len(meta.MediaType) <= 128 && storage.ValidTaskText(meta.MediaType) &&
		!strings.ContainsAny(meta.MediaType, "\r\n")
}

func (k archivedKnowledge) finishDocuments(ctx context.Context, out *storage.RuntimeArchive) error {
	counts := make(map[storage.DocumentRef]int)
	var rows []runtimeDocumentRevision
	for ref, row := range k.documents {
		if err := ctx.Err(); err != nil {
			return err
		}
		heads := k.documentHeads[ref.DocumentScope]
		index, found := findDocumentHead(heads, ref.Name)
		if !found || ref.Version > heads[index].Version {
			return ErrNodeIntegrity
		}
		base := ref
		base.Version = 0
		counts[base]++
		content, err := k.open(ref.Project, documentRevisionKey(ref), row.Envelope, row.Meta.Size)
		clear(content)
		if err != nil {
			return err
		}
		rows = append(rows, row)
	}
	for _, heads := range k.documentHeads {
		for _, head := range heads {
			base := head.DocumentRef
			base.Version = 0
			if counts[base] != head.Version || k.documents[head.DocumentRef].Meta != head {
				return ErrNodeIntegrity
			}
		}
	}
	if len(rows) == 0 {
		return nil
	}
	slices.SortFunc(rows, func(a, b runtimeDocumentRevision) int {
		return strings.Compare(documentRevisionKey(a.Meta.DocumentRef), documentRevisionKey(b.Meta.DocumentRef))
	})
	out.OpenDocuments = func(ctx context.Context) (storage.CutoverDocuments, error) {
		return &archivedDocumentStream{ctx: ctx, rows: rows, source: k}, nil
	}
	out.Knowledge.Documents = len(rows)
	return nil
}

type archivedDocumentStream struct {
	ctx    context.Context
	rows   []runtimeDocumentRevision
	source archivedKnowledge
	pos    int
}

func (r *archivedDocumentStream) Next() bool {
	if r.ctx.Err() != nil || r.pos == len(r.rows) {
		return false
	}
	r.pos++
	return true
}

func (r *archivedDocumentStream) Document() (storage.Document, error) {
	row := r.rows[r.pos-1]
	body, err := r.source.open(row.Meta.Project, documentRevisionKey(row.Meta.DocumentRef), row.Envelope, row.Meta.Size)
	return storage.Document{DocumentMeta: row.Meta, Content: body}, err
}

func (r *archivedDocumentStream) Err() error   { return r.ctx.Err() }
func (r *archivedDocumentStream) Close() error { return nil }
