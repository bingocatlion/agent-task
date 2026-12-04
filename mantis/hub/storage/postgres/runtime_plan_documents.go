// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func publishRuntimePlanDocument(ctx context.Context, tx pgx.Tx, keys runtimePlanKeys, key storage.ProjectKey, change, actor string,
	file storage.ImportFile, body []byte, now time.Time,
) (storage.DocumentMeta, error) {
	ref := storage.DocumentRef{DocumentScope: storage.DocumentScope{Project: key.Project, Change: change}, Name: file.Document}
	meta := storage.DocumentMeta{DocumentRef: ref, Author: actor, Created: now, Size: len(body), MediaType: "text/markdown"}
	if file.Path == "metadata.json" {
		meta.MediaType = "application/json"
	}
	prior, err := loadRuntimeDocument(ctx, tx, key, ref)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return meta, err
	}
	if err == nil && prior.MediaType == meta.MediaType && prior.Size == meta.Size {
		saved, err := prior.open(keys)
		if err != nil {
			return meta, err
		}
		if bytes.Equal(saved, body) {
			return prior.DocumentMeta, nil
		}
	}
	meta.Version = prior.Version + 1
	sealed, err := keys.seal(body, "plan-document", change, meta.Name, strconv.Itoa(meta.Version))
	if err != nil {
		return meta, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO mantis.plan_documents(tenant_id,project_id,change_key,name,version,media_type,author,created_at,content_size,content)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, key.Tenant, key.Project, change, meta.Name, meta.Version,
		meta.MediaType, meta.Author, meta.Created, meta.Size, sealed)
	return meta, err
}

func resolveRuntimeDocumentScope(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, scope storage.DocumentScope) (storage.DocumentScope, error) {
	if scope.TaskID != "" {
		var change string
		err := tx.QueryRow(ctx, `SELECT change_key FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND id=$3`,
			key.Tenant, key.Project, scope.TaskID).Scan(&change)
		if errors.Is(err, pgx.ErrNoRows) {
			return scope, claimFault("NOT_FOUND", "Task not found.")
		}
		if err == nil && scope.Change != "" && scope.Change != change {
			return scope, claimFault("VALIDATION", "The task belongs to a different change.")
		}
		scope.Change = change
		return scope, err
	}
	if scope.Change == "" {
		return scope, nil
	}
	version, err := runtimePlanVersion(ctx, tx, key, scope.Change)
	if err == nil && version == 0 {
		return scope, claimFault("NOT_FOUND", "Change not found.")
	}
	return scope, err
}

func (s *Schema) ListRuntimePlanDocuments(ctx context.Context, key storage.ProjectKey, token string, scope storage.DocumentScope) ([]storage.DocumentMeta, error) {
	if scope.Project != key.Project {
		return nil, claimFault("VALIDATION", "Document project does not match the requested project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	out := []storage.DocumentMeta{}
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		out = []storage.DocumentMeta{}
		if _, err := runtimeReadAccess(ctx, tx, key, token); err != nil {
			return err
		}
		resolved, err := resolveRuntimeDocumentScope(ctx, tx, key, scope)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT DISTINCT ON(name) name,version,media_type,author,created_at,content_size FROM mantis.plan_documents
			WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND task_id=$4 ORDER BY name,version DESC`,
			key.Tenant, key.Project, resolved.Change, resolved.TaskID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			meta := storage.DocumentMeta{DocumentRef: storage.DocumentRef{DocumentScope: resolved}}
			if err := rows.Scan(&meta.Name, &meta.Version, &meta.MediaType, &meta.Author, &meta.Created, &meta.Size); err != nil {
				return err
			}
			meta.Created = meta.Created.UTC()
			out = append(out, meta)
		}
		return rows.Err()
	})
	return out, err
}

func (s *Schema) ReadRuntimePlanDocument(ctx context.Context, key storage.ProjectKey, token string, ref storage.DocumentRef) (storage.Document, error) {
	if ref.Project != key.Project {
		return storage.Document{}, claimFault("VALIDATION", "Document project does not match the requested project.")
	}
	ctx = storage.WithDocumentCredentialOperation(ctx, ref, storage.CredentialDocumentRead)
	var out storage.Document
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := runtimeReadAccess(ctx, tx, key, token); err != nil {
			return err
		}
		resolved, err := resolveRuntimeDocumentScope(ctx, tx, key, ref.DocumentScope)
		if err != nil {
			return err
		}
		ref.DocumentScope = resolved
		found, err := loadRuntimeDocument(ctx, tx, key, ref)
		if errors.Is(err, pgx.ErrNoRows) {
			return claimFault("NOT_FOUND", "Document not found.")
		}
		if err != nil {
			return err
		}
		keys, err := s.runtimePlanKeys(ctx, tx, key, false)
		if err != nil {
			return err
		}
		out = storage.Document{DocumentMeta: found.DocumentMeta}
		out.Content, err = found.open(keys)
		return err
	})
	return out, err
}
