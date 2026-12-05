// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"math"
	"slices"

	"mantis.local/mantis/hub/storage"
)

func (s *TenantStore) publishRuntimePlanDocuments(ctx context.Context, tx *runtimeMutation, in storage.PlanBundleInput,
	files []storage.ImportFile,
) ([]storage.DocumentMeta, error) {
	scope := storage.DocumentScope{Project: in.Project, Change: in.Change}
	heads, err := readDocumentHeads(ctx, tx.snapshot, scope)
	if err != nil {
		return nil, err
	}
	out := make([]storage.DocumentMeta, 0, len(files))
	changed := false
	for _, file := range files {
		body := []byte(in.Files[file.Path])
		meta := storage.DocumentMeta{DocumentRef: storage.DocumentRef{DocumentScope: scope, Name: file.Document, Version: 1},
			MediaType: "text/markdown", Author: runtimeOwner, Created: tx.snapshot.observedTime(), Size: len(body)}
		if file.Path == "metadata.json" {
			meta.MediaType = "application/json"
		}
		index, found := findDocumentHead(heads, file.Document)
		if found {
			prior := heads[index]
			if prior.MediaType == meta.MediaType && prior.Size == meta.Size {
				same, err := planDocumentMatches(ctx, tx.snapshot, prior, body)
				if err != nil {
					return nil, err
				}
				if same {
					out = append(out, prior)
					continue
				}
			}
			if prior.Version == math.MaxInt {
				return nil, ErrNodeIntegrity
			}
			meta.Version = prior.Version + 1
			heads[index] = meta
		} else {
			heads = slices.Insert(heads, index, meta)
		}
		key := documentRevisionKey(meta.DocumentRef)
		sealed, err := s.contentKeys.Seal(tx.snapshot.tenant, in.Project, []byte(key), body)
		if err != nil {
			return nil, err
		}
		if err := tx.put(key, runtimeDocumentRevision{Meta: meta, Envelope: sealed}); err != nil {
			return nil, err
		}
		out = append(out, meta)
		changed = true
	}
	if changed {
		return out, tx.put(documentHeadKey(scope), heads)
	}
	return out, nil
}

func planDocumentMatches(ctx context.Context, view Snapshot, meta storage.DocumentMeta, body []byte) (bool, error) {
	key := documentRevisionKey(meta.DocumentRef)
	row, found, err := record[runtimeDocumentRevision](ctx, view, key)
	if err != nil {
		return false, err
	}
	if !found || row.Meta != meta {
		return false, ErrNodeIntegrity
	}
	prior, err := view.store.contentKeys.Open(view.tenant, meta.Project, []byte(key), row.Envelope)
	if err != nil {
		return false, err
	}
	if len(prior) != meta.Size {
		return false, ErrNodeIntegrity
	}
	return bytes.Equal(prior, body), nil
}
