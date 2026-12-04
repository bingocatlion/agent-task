// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) stageCutoverDocuments(ctx context.Context, tx pgx.Tx, tenant string,
	open func(context.Context) (storage.CutoverDocuments, error), copied map[string]int64, augment bool) (bool, error) {
	if open == nil || copied["plan_documents"] > 0 {
		return false, nil
	}
	rows, err := open(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	protected := []string{"plan_documents", "plan_content_keys"}
	if augment {
		for _, table := range protected {
			if err := toggleCutoverTrigger(ctx, tx, table, stagedWriteFence, false); err != nil {
				return false, err
			}
		}
	}
	count, err := s.copyCutoverDocuments(ctx, tx, tenant, rows)
	if err != nil {
		return false, fmt.Errorf("copy protected documents: %w", cutoverDatabaseError(err))
	}
	if augment {
		for _, table := range protected {
			if err := toggleCutoverTrigger(ctx, tx, table, stagedWriteFence, true); err != nil {
				return false, err
			}
		}
	}
	copied["plan_documents"] = count
	return true, nil
}

func (s *Schema) copyCutoverDocuments(ctx context.Context, tx pgx.Tx, tenant string, rows storage.CutoverDocuments) (int64, error) {
	var count int64
	var keys runtimePlanKeys
	for rows.Next() {
		document, err := rows.Document()
		if err != nil {
			return count, err
		}
		key := storage.ProjectKey{Tenant: tenant, Project: document.Project}
		if keys.keyring == nil || keys.project != key.Project {
			keys, err = s.runtimePlanKeys(ctx, tx, key, true)
		}
		if err == nil {
			err = insertRuntimeDocument(ctx, tx, key, keys, document)
		}
		clear(document.Content)
		if err != nil {
			return count, err
		}
		count++
	}
	return count, errors.Join(rows.Err(), rows.Close())
}
